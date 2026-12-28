<?php

declare(strict_types=1);

/**
 * This file is part of the FreeDSx Event Loop package.
 *
 * (c) Chad Sikorra <Chad.Sikorra@gmail.com>
 *
 * For the full copyright and license information, please view the LICENSE
 * file that was distributed with this source code.
 */

namespace FreeDSx\EventLoop\Scheduler;

use Closure;
use FreeDSx\EventLoop\Exception\DeadlockException;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\TaskNotStartedException;
use SplQueue;
use Throwable;

use function count;
use function function_exists;
use function hrtime;
use function max;
use function min;
use function pcntl_signal_dispatch;
use function spl_object_id;
use function sprintf;

/**
 * Decides which task runs next.
 *
 * @internal
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
class Scheduler
{
    private const NANOSECONDS = 1_000_000_000;

    /**
     * A signal just before the wait is only noticed after it.
     */
    private const LONGEST_WAIT = self::NANOSECONDS;

    /**
     * The deadline of a longer timeout would not fit into an integer.
     */
    private const LONGEST_TIMEOUT_SECONDS = 4_611_686_018;

    /**
     * Shorter turns leave more work half done at once, and the garbage collector scans all of it.
     */
    private const TURN = 20_000_000;

    /**
     * @var SplQueue<array{Task, mixed}>
     */
    private SplQueue $ready;

    /**
     * @var array<int, Task>
     */
    private array $tasks = [];

    private ?Task $current = null;

    private int $turnStart = 0;

    private bool $isRunning = false;

    public function __construct(private readonly TimerQueue $timers)
    {
        $this->ready = new SplQueue();
    }

    /**
     * @throws DeadlockException
     * @throws EventLoopException
     * @throws Throwable
     */
    public function run(
        Closure $main,
        StreamWaits $streams,
    ): void {
        // The tasks of a stopped loop can still be cleaning up.
        if ($this->isRunning || $this->tasks !== []) {
            throw new EventLoopException('The event loop is already running.');
        }

        $this->isRunning = true;
        try {
            $streams->open();
            $this->spawn($main);
            while ($this->tasks !== []) {
                $this->tick($streams);
            }
        } finally {
            $this->isRunning = false;
            $this->dropTasks();
            $streams->close();
        }
    }

    /**
     * @throws EventLoopException
     * @throws TaskNotStartedException when there is no memory for the task.
     */
    public function spawn(Closure $work): Task
    {
        if (!$this->isRunning) {
            throw new EventLoopException('A task can only be started while the event loop is running.');
        }

        $task = new Task($work);
        $task->prepare();
        $this->tasks[spl_object_id($task)] = $task;
        $this->ready->enqueue([
            $task,
            null,
        ]);

        return $task;
    }

    /**
     * @throws EventLoopException when not called from a task.
     */
    public function currentTask(): Task
    {
        if ($this->current === null || !$this->current->isCurrent()) {
            throw new EventLoopException('Only a task of a running event loop can wait.');
        }

        return $this->current;
    }

    /**
     * Returns false outside of a task.
     */
    public function isTurnOver(): bool
    {
        return $this->current !== null
            && $this->current->isCurrent()
            && hrtime(true) - $this->turnStart >= self::TURN;
    }

    /**
     * Has to come before anything that can wake the task.
     *
     * @throws EventLoopException
     */
    public function startWait(): Task
    {
        $task = $this->currentTask();
        $task->startWait();

        return $task;
    }

    /**
     * Returns the value the task is woken with.
     *
     * @throws EventLoopException when PHP cannot pause it here.
     */
    public function suspend(
        Task $task,
        ?float $timeout = null,
    ): mixed {
        if ($timeout === null || $timeout >= self::LONGEST_TIMEOUT_SECONDS) {
            return $task->suspend();
        }

        $this->timers->start(
            $task,
            hrtime(true) + self::toNanoseconds($timeout),
        );
        try {
            return $task->suspend();
        } finally {
            $this->timers->stop($task);
        }
    }

    /**
     * Returns false when the task no longer waits.
     */
    public function wake(
        Task $task,
        mixed $value = Wakeup::Ready,
    ): bool {
        if (!$task->stopWait()) {
            return false;
        }

        $this->ready->enqueue([
            $task,
            $value,
        ]);

        return true;
    }

    private function tick(StreamWaits $streams): void
    {
        $this->runReady();
        if ($this->tasks === []) {
            return;
        }
        self::handleSignals();
        if ($this->ready->isEmpty() && $this->timers->isEmpty() && $streams->isEmpty()) {
            throw new DeadlockException(sprintf(
                'Nothing can wake the %d tasks that are left.',
                count($this->tasks),
            ));
        }

        $streams->poll($this->untilNextTask());
        foreach ($this->timers->takeExpired(hrtime(true)) as $task) {
            $this->wake(
                $task,
                Wakeup::TimedOut,
            );
        }
    }

    private function runReady(): void
    {
        for ($left = $this->ready->count(); $left > 0; $left--) {
            [$task, $value] = $this->ready->dequeue();

            $this->current = $task;
            $this->turnStart = hrtime(true);
            try {
                $hasEnded = $task->run($value);
            } finally {
                $this->current = null;
            }

            if ($hasEnded) {
                unset($this->tasks[spl_object_id($task)]);
                $task->end();
            }
        }
    }

    /**
     * Older PHP versions drop an asynchronous signal that arrives while an exception is thrown.
     */
    private static function handleSignals(): void
    {
        if (function_exists('pcntl_signal_dispatch')) {
            pcntl_signal_dispatch();
        }
    }

    private function untilNextTask(): int
    {
        if (!$this->ready->isEmpty()) {
            return 0;
        }
        $alarm = $this->timers->nextAlarm();
        if ($alarm === null) {
            return self::LONGEST_WAIT;
        }

        return max(
            0,
            min(
                self::LONGEST_WAIT,
                $alarm - hrtime(true),
            ),
        );
    }

    private function dropTasks(): void
    {
        foreach ($this->tasks as $task) {
            try {
                $task->end();
            } catch (Throwable) {
                // Only the exception that stopped the loop is reported.
            }
        }

        $this->tasks = [];
        $this->ready = new SplQueue();
        $this->timers->clear();
    }

    private static function toNanoseconds(float $seconds): int
    {
        $positive = max(
            0.0,
            $seconds,
        );

        return (int) ($positive * self::NANOSECONDS);
    }
}
