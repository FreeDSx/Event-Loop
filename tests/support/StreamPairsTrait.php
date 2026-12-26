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

namespace Tests\Support\FreeDSx\EventLoop;

use FreeDSx\EventLoop\Poller\PollerType;

use function fread;
use function fwrite;
use function stream_select;
use function stream_set_blocking;
use function stream_set_read_buffer;
use function stream_socket_pair;

use const PHP_OS_FAMILY;
use const STREAM_PF_INET;
use const STREAM_PF_UNIX;
use const STREAM_SOCK_STREAM;

trait StreamPairsTrait
{
    /**
     * @return array<string, array{PollerType}>
     */
    public static function pollerProvider(): array
    {
        $pollers = [];
        foreach (PollerType::cases() as $type) {
            if ($type->isAvailable()) {
                $pollers[$type->name] = [$type];
            }
        }

        return $pollers;
    }

    /**
     * @return array{resource, resource}|null
     */
    private static function tryStreamPair(): ?array
    {
        $pair = @stream_socket_pair(
            PHP_OS_FAMILY === 'Windows'
                ? STREAM_PF_INET
                : STREAM_PF_UNIX,
            STREAM_SOCK_STREAM,
            0,
        );
        if ($pair === false) {
            return null;
        }

        [$near, $far] = $pair;
        foreach ([$near, $far] as $stream) {
            stream_set_blocking(
                $stream,
                false,
            );
            stream_set_read_buffer(
                $stream,
                0,
            );
        }

        return [$near, $far];
    }

    /**
     * @return array{resource, resource}
     */
    private static function streamPair(): array
    {
        $pair = self::tryStreamPair();
        self::assertNotNull($pair);

        return $pair;
    }

    /**
     * @param resource $stream
     */
    private static function awaitArrival($stream): void
    {
        $read = [$stream];
        $write = null;
        $except = null;

        self::assertSame(
            1,
            stream_select(
                $read,
                $write,
                $except,
                10,
            ),
        );
    }

    /**
     * @param resource $stream
     * @param positive-int $length
     */
    private static function read(
        $stream,
        int $length = 65_536,
    ): string {
        return (string) fread(
            $stream,
            $length,
        );
    }

    /**
     * @param resource $stream
     */
    private static function write(
        $stream,
        string $data,
    ): int {
        return (int) @fwrite(
            $stream,
            $data,
        );
    }
}
