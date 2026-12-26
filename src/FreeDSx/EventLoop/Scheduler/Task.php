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
use Fiber;
use FiberError;
use FreeDSx\EventLoop\Exception\EventLoopException;

/**
 * Work that can pause and go on later.
 *
 * @internal
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
class Task
{
    /**
     * @var Fiber<mixed, mixed, mixed, mixed>|null
     */
    private ?Fiber $fiber;

    private bool $isWaiting = false;

    public function __construct(Closure $work)
    {
        $this->fiber = new Fiber($work);
    }

    /**
     * Returns false inside a fiber that the work started itself.
     */
    public function isCurrent(): bool
    {
        return $this->fiber !== null
            && $this->fiber === Fiber::getCurrent();
    }

    /**
     * @throws EventLoopException when the task already waits.
     */
    public function startWait(): void
    {
        if ($this->isWaiting) {
            throw new EventLoopException('The task already waits.');
        }
        $this->isWaiting = true;
    }

    /**
     * Returns whether the task was waiting.
     */
    public function stopWait(): bool
    {
        $wasWaiting = $this->isWaiting;
        $this->isWaiting = false;

        return $wasWaiting;
    }

    /**
     * Returns whether the work has ended.
     */
    public function run(mixed $value): bool
    {
        if ($this->fiber === null) {
            return true;
        }
        if ($this->fiber->isStarted()) {
            $this->fiber->resume($value);
        } else {
            $this->fiber->start();
        }

        return $this->fiber->isTerminated();
    }

    /**
     * Returns the value the work goes on with.
     *
     * @throws EventLoopException when PHP cannot pause it here.
     */
    public function suspend(): mixed
    {
        try {
            return Fiber::suspend();
        } catch (FiberError $e) {
            $this->isWaiting = false;

            throw new EventLoopException(
                'A signal handler cannot wait, and neither can a destructor before PHP 8.4.',
                previous: $e,
            );
        }
    }

    public function hasEnded(): bool
    {
        return $this->fiber === null;
    }

    /**
     * Frees the fiber even while a timer still holds the task.
     */
    public function end(): void
    {
        $this->isWaiting = false;
        $this->fiber = null;
    }
}
