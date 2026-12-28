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
use FreeDSx\EventLoop\Exception\ChannelClosedException;
use FreeDSx\EventLoop\Exception\DeadlockException;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\StreamReleasedException;
use FreeDSx\EventLoop\Exception\TaskNotStartedException;
use FreeDSx\EventLoop\Exception\TimeoutException;
use FreeDSx\EventLoop\Exception\TooManyStreamsException;
use FreeDSx\EventLoop\Poller\Interest;
use FreeDSx\EventLoop\Poller\PollerType;
use FreeDSx\EventLoop\Scheduler\Scheduler;
use FreeDSx\EventLoop\Scheduler\StreamWaits;
use FreeDSx\EventLoop\Scheduler\TimerQueue;
use FreeDSx\EventLoop\Scheduler\Wakeup;
use Throwable;

use function class_exists;

/**
 * Runs tasks side by side in one process.
 *
 * @api
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
final class EventLoop
{
    /**
     * Autoloading fails once a process is out of file descriptors.
     */
    private const NEEDED_ANYTIME = [
        Wakeup::class,
        ChannelClosedException::class,
        DeadlockException::class,
        StreamReleasedException::class,
        TaskNotStartedException::class,
        TimeoutException::class,
        TooManyStreamsException::class,
    ];

    private function __construct(
        private readonly Scheduler $scheduler,
        private readonly StreamWaits $streams,
        private readonly PollerType $pollerType,
    ) {}

    /**
     * Uses the best poller of this PHP version by default.
     *
     * @throws EventLoopException when this PHP version does not have the poller.
     */
    public static function create(?PollerType $pollerType = null): self
    {
        $pollerType ??= PollerType::best();
        if (!$pollerType->isAvailable()) {
            throw new EventLoopException('Waiting on streams this way requires PHP 8.6.');
        }
        foreach (self::NEEDED_ANYTIME as $class) {
            class_exists($class);
        }
        $scheduler = new Scheduler(new TimerQueue());

        return new self(
            $scheduler,
            new StreamWaits(
                $scheduler,
                $pollerType,
            ),
            $pollerType,
        );
    }

    /**
     * Returns once every task has ended.
     *
     * @throws DeadlockException when tasks are left that nothing can wake.
     * @throws EventLoopException when the loop is already running.
     * @throws TaskNotStartedException when there is no memory for a task.
     * @throws Throwable when a task throws it.
     */
    public function run(Closure $main): void
    {
        $this->scheduler->run(
            $main,
            $this->streams,
        );
    }

    /**
     * An exception that leaves the task stops the loop.
     *
     * @throws EventLoopException when the loop is not running.
     * @throws TaskNotStartedException when there is no memory for the task.
     */
    public function spawn(Closure $task): void
    {
        $this->scheduler->spawn($task);
    }

    /**
     * Pauses only this task.
     *
     * @param float $seconds Zero lets the other tasks run once.
     * @throws EventLoopException when not called from a task.
     */
    public function sleep(float $seconds): void
    {
        $this->scheduler->suspend(
            $this->scheduler->startWait(),
            $seconds,
        );
    }

    /**
     * Whether this task has gone on for so long that it should let the others run.
     *
     * @return bool false outside of a task.
     */
    public function isTurnOver(): bool
    {
        return $this->scheduler->isTurnOver();
    }

    /**
     * Waits until there is something to read or the connection is lost.
     *
     * @param resource $stream
     * @return bool false when the timeout in seconds passes first.
     * @throws StreamReleasedException when the stream is released during the wait.
     * @throws TooManyStreamsException when the stream is past the limit.
     * @throws EventLoopException when it cannot wait here or on this stream.
     */
    public function awaitReadable(
        $stream,
        ?float $timeout = null,
    ): bool {
        return $this->streams->await(
            $stream,
            Interest::Read,
            $timeout,
        );
    }

    /**
     * Waits until the stream takes data or the connection is lost.
     *
     * @param resource $stream
     * @return bool false when the timeout in seconds passes first.
     * @throws StreamReleasedException when the stream is released during the wait.
     * @throws TooManyStreamsException when the stream is past the limit.
     * @throws EventLoopException when it cannot wait here or on this stream.
     */
    public function awaitWritable(
        $stream,
        ?float $timeout = null,
    ): bool {
        return $this->streams->await(
            $stream,
            Interest::Write,
            $timeout,
        );
    }

    /**
     * Has to be called before closing a stream that was waited on.
     *
     * @param resource $stream
     */
    public function release($stream): void
    {
        $this->streams->release($stream);
    }

    /**
     * The most streams that can be waited on at once, or null without a limit.
     */
    public function maxStreams(): ?int
    {
        return $this->pollerType->maxStreams();
    }

    /**
     * @internal
     */
    public function scheduler(): Scheduler
    {
        return $this->scheduler;
    }
}
