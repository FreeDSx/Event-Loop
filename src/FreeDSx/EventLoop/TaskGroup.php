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

namespace FreeDSx\EventLoop;

use Closure;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\TaskNotStartedException;
use FreeDSx\EventLoop\Scheduler\Scheduler;
use FreeDSx\EventLoop\Scheduler\Task;
use FreeDSx\EventLoop\Scheduler\Wakeup;

use function hrtime;
use function spl_object_id;

/**
 * Starts tasks and waits for all of them to end.
 *
 * @api
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
final class TaskGroup
{
    private const NANOSECONDS = 1_000_000_000;

    private readonly Scheduler $scheduler;

    /**
     * @var array<int, Task>
     */
    private array $running = [];

    private int $nextKey = 0;

    /**
     * @var array<int, Task>
     */
    private array $waiting = [];

    public function __construct(EventLoop $loop)
    {
        $this->scheduler = $loop->scheduler();
    }

    /**
     * An exception that leaves the task stops the loop.
     *
     * @throws EventLoopException when the loop is not running.
     * @throws TaskNotStartedException when there is no memory for the task.
     */
    public function spawn(Closure $task): void
    {
        $key = $this->nextKey++;
        $this->running[$key] = $this->scheduler->spawn(function () use ($task, $key): void {
            try {
                $task();
            } finally {
                $this->finish($key);
            }
        });
    }

    /**
     * Waits until no task of the group is running.
     *
     * @return bool false when the timeout in seconds passes first.
     * @throws EventLoopException when it has to wait and is not called from a task.
     */
    public function wait(?float $timeout = null): bool
    {
        $this->dropEnded();
        $started = hrtime(true);
        while ($this->running !== []) {
            $left = $timeout === null
                ? null
                : $timeout - (hrtime(true) - $started) / self::NANOSECONDS;
            if (!$this->awaitLast($left)) {
                return false;
            }
        }

        return true;
    }

    private function awaitLast(?float $timeout): bool
    {
        $task = $this->scheduler->startWait();
        $this->waiting[spl_object_id($task)] = $task;
        try {
            $outcome = $this->scheduler->suspend(
                $task,
                $timeout,
            );
        } finally {
            unset($this->waiting[spl_object_id($task)]);
        }

        return $outcome !== Wakeup::TimedOut;
    }

    private function finish(int $key): void
    {
        unset($this->running[$key]);
        if ($this->running !== []) {
            return;
        }

        $waiting = $this->waiting;
        $this->waiting = [];
        foreach ($waiting as $task) {
            $this->scheduler->wake($task);
        }
    }

    private function dropEnded(): void
    {
        foreach ($this->running as $key => $task) {
            if ($task->hasEnded()) {
                unset($this->running[$key]);
            }
        }
    }
}
