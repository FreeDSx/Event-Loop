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

use FreeDSx\EventLoop\Exception\ChannelClosedException;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\TimeoutException;
use FreeDSx\EventLoop\Scheduler\Scheduler;
use FreeDSx\EventLoop\Scheduler\Task;
use FreeDSx\EventLoop\Scheduler\Wakeup;
use SplQueue;

use function spl_object_id;
use function sprintf;

/**
 * Passes values between tasks in order.
 *
 * @api
 *
 * @template T
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
final class Channel
{
    private readonly Scheduler $scheduler;

    /**
     * @var SplQueue<T>
     */
    private readonly SplQueue $values;

    /**
     * @var array<int, Task>
     */
    private array $poppers = [];

    private bool $isClosed = false;

    public function __construct(EventLoop $loop)
    {
        $this->scheduler = $loop->scheduler();
        $this->values = new SplQueue();
    }

    /**
     * @param T $value
     * @throws ChannelClosedException when the channel is closed.
     */
    public function push(mixed $value): void
    {
        if ($this->isClosed) {
            throw new ChannelClosedException('The channel is closed.');
        }
        if (!$this->handOver($value)) {
            $this->values->enqueue($value);
        }
    }

    /**
     * Takes the oldest value or waits for one.
     *
     * @return T
     * @throws ChannelClosedException when the channel is closed and empty.
     * @throws TimeoutException when no value arrives within the timeout in seconds.
     * @throws EventLoopException when it has to wait and is not called from a task.
     */
    public function pop(?float $timeout = null): mixed
    {
        if (!$this->values->isEmpty()) {
            return $this->values->dequeue();
        }
        if ($this->isClosed) {
            throw new ChannelClosedException('The channel is closed.');
        }

        $task = $this->scheduler->startWait();
        $this->poppers[spl_object_id($task)] = $task;
        $this->closeAgainIfClosed();
        try {
            $value = $this->scheduler->suspend(
                $task,
                $timeout,
            );
        } finally {
            unset($this->poppers[spl_object_id($task)]);
        }

        if ($value === Wakeup::TimedOut) {
            throw new TimeoutException(sprintf(
                'The channel stayed empty for %s seconds.',
                $timeout,
            ));
        }
        if ($value === Wakeup::Gone) {
            throw new ChannelClosedException('The channel was closed while waiting for a value.');
        }

        /** @var T $value */
        return $value;
    }

    public function isEmpty(): bool
    {
        return $this->values->isEmpty();
    }

    /**
     * Safe to call from a signal handler.
     */
    public function close(): void
    {
        $this->isClosed = true;

        $poppers = $this->poppers;
        $this->poppers = [];
        foreach ($poppers as $popper) {
            $this->scheduler->wake(
                $popper,
                Wakeup::Gone,
            );
        }
    }

    /**
     * A signal handler can close the channel just before the wait begins.
     */
    private function closeAgainIfClosed(): void
    {
        if ($this->isClosed) {
            $this->close();
        }
    }

    /**
     * @param T $value
     */
    private function handOver(mixed $value): bool
    {
        foreach ($this->poppers as $id => $popper) {
            unset($this->poppers[$id]);
            if ($this->scheduler->wake($popper, $value)) {
                return true;
            }
        }

        return false;
    }
}
