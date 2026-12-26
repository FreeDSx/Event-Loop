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

use Io\Poll\Context;

use function class_exists;

use const PHP_FD_SETSIZE;

/**
 * The ways to wait on many streams at once.
 *
 * @api
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
enum PollerType
{
    /**
     * Requires PHP 8.6 and has no limit on streams.
     */
    case Native;

    /**
     * Works on every PHP version for a limited number of streams.
     */
    case Select;

    /**
     * @internal
     */
    public static function best(): self
    {
        return self::Native->isAvailable()
            ? self::Native
            : self::Select;
    }

    /**
     * @internal
     */
    public function isAvailable(): bool
    {
        return $this === self::Select
            || class_exists(Context::class);
    }

    /**
     * @internal
     */
    public function maxStreams(): ?int
    {
        return $this === self::Native
            ? null
            : PHP_FD_SETSIZE;
    }

    /**
     * @internal
     */
    public function open(): PollerInterface
    {
        return $this === self::Native
            ? new NativePoller()
            : new SelectPoller(PHP_FD_SETSIZE);
    }
}
