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

use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\StreamReleasedException;
use FreeDSx\EventLoop\Poller\Interest;
use FreeDSx\EventLoop\Poller\PollerInterface;
use FreeDSx\EventLoop\Poller\PollerType;

use function get_resource_id;

/**
 * Knows which task waits on which stream.
 *
 * @internal
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
class StreamWaits
{
    private const NOBODY = [
        Interest::Read->value => [],
        Interest::Write->value => [],
    ];

    private ?PollerInterface $poller = null;

    /**
     * @var array<int, array<int, Task>> The tasks by interest and stream id.
     */
    private array $waiting = self::NOBODY;

    public function __construct(
        private readonly Scheduler $scheduler,
        private readonly PollerType $pollerType,
    ) {}

    /**
     * A poller cannot be shared with a forked process.
     */
    public function open(): void
    {
        $this->poller = $this->pollerType->open();
    }

    public function close(): void
    {
        $this->poller = null;
        $this->waiting = self::NOBODY;
    }

    public function isEmpty(): bool
    {
        return $this->waiting === self::NOBODY;
    }

    /**
     * @param resource $stream
     * @throws EventLoopException
     */
    public function await(
        $stream,
        Interest $interest,
        ?float $timeout,
    ): bool {
        $task = $this->scheduler->currentTask();
        $id = get_resource_id($stream);
        $side = $interest->value;
        if (isset($this->waiting[$side][$id])) {
            throw new EventLoopException('Another task already waits on this stream.');
        }

        $this->poller?->watch(
            $stream,
            $interest,
        );
        $task->startWait();
        $this->waiting[$side][$id] = $task;
        try {
            $outcome = $this->scheduler->suspend(
                $task,
                $timeout,
            );
        } finally {
            $isReleased = ($this->waiting[$side][$id] ?? null) !== $task;
            if (!$isReleased) {
                unset($this->waiting[$side][$id]);
            }
        }

        if ($isReleased) {
            throw new StreamReleasedException('The stream was released while waiting on it.');
        }
        if ($outcome !== Wakeup::TimedOut) {
            return true;
        }
        $this->poller?->unwatch(
            $id,
            $interest,
        );

        return false;
    }

    /**
     * @param resource $stream
     */
    public function release($stream): void
    {
        $id = get_resource_id($stream);
        $this->poller?->forget($id);

        foreach (Interest::cases() as $interest) {
            $task = $this->waiting[$interest->value][$id] ?? null;
            unset($this->waiting[$interest->value][$id]);
            if ($task !== null) {
                $this->scheduler->wake(
                    $task,
                    Wakeup::Gone,
                );
            }
        }
    }

    /**
     * Wakes the tasks whose streams become ready within this time.
     *
     * @throws EventLoopException
     */
    public function poll(int $nanoseconds): void
    {
        if ($nanoseconds === 0 && $this->isEmpty()) {
            return;
        }

        foreach ($this->poller?->poll($nanoseconds) ?? [] as [$id, $interest]) {
            $task = $this->waiting[$interest->value][$id] ?? null;
            if ($task !== null) {
                $this->scheduler->wake($task);
            }
        }
    }
}
