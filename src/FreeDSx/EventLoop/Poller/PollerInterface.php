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

namespace FreeDSx\EventLoop\Poller;

use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\TooManyStreamsException;

/**
 * Asks the operating system which streams are ready.
 *
 * @internal
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
interface PollerInterface
{
    /**
     * Watches the stream until it is reported once.
     *
     * @param resource $stream
     * @throws TooManyStreamsException
     * @throws EventLoopException when the stream cannot be watched.
     */
    public function watch(
        $stream,
        Interest $interest,
    ): void;

    public function unwatch(
        int $streamId,
        Interest $interest,
    ): void;

    /**
     * Has to be called before the stream is closed.
     */
    public function forget(int $streamId): void;

    /**
     * Waits until a stream is ready, a signal arrives or the time is over.
     *
     * @return list<array{int, Interest}>
     * @throws EventLoopException
     */
    public function poll(int $nanoseconds): array;
}
