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

namespace Tests\Integration\FreeDSx\EventLoop;

use FreeDSx\EventLoop\EventLoop;
use FreeDSx\EventLoop\Exception\TooManyStreamsException;
use FreeDSx\EventLoop\Poller\PollerType;
use FreeDSx\EventLoop\TaskGroup;
use PHPUnit\Framework\TestCase;
use Tests\Support\FreeDSx\EventLoop\StreamPairsTrait;

use function function_exists;
use function posix_getrlimit;
use function posix_setrlimit;

use const POSIX_RLIMIT_NOFILE;

final class StreamLimitTest extends TestCase
{
    use StreamPairsTrait;

    private const PAIRS = 700;

    private const TIMEOUT = 10.0;

    protected function setUp(): void
    {
        if (!function_exists('posix_setrlimit')) {
            return;
        }

        $hard = (posix_getrlimit() ?: [])['hard openfiles'] ?? 0;
        @posix_setrlimit(
            POSIX_RLIMIT_NOFILE,
            3 * self::PAIRS,
            $hard === 'unlimited'
                ? -1
                : (int) $hard,
        );
    }

    public function testOnlyTheStreamsPastTheLimitAreRefused(): void
    {
        $pairs = $this->streamPairs();
        $loop = EventLoop::create(PollerType::Select);
        $refused = 0;
        $served = 0;

        $loop->run(function () use ($loop, $pairs, &$refused, &$served): void {
            $clients = new TaskGroup($loop);
            foreach ($pairs as [$near]) {
                $clients->spawn(function () use ($loop, $near, &$refused, &$served): void {
                    try {
                        $loop->awaitReadable(
                            $near,
                            self::TIMEOUT,
                        );
                        $served += self::read($near) === 'x' ? 1 : 0;
                    } catch (TooManyStreamsException) {
                        $refused++;
                    }
                });
            }
            $loop->sleep(0.01);
            $this->writeToAll($pairs);
            $clients->wait();
        });

        self::assertGreaterThan(
            0,
            $refused,
        );
        self::assertGreaterThan(
            200,
            $served,
        );
        self::assertSame(
            self::PAIRS,
            $refused + $served,
        );
    }

    public function testTheNativePollerHasNoSuchLimit(): void
    {
        if (!PollerType::Native->isAvailable()) {
            self::markTestSkipped('PHP 8.6 is required.');
        }
        $pairs = $this->streamPairs();
        $loop = EventLoop::create(PollerType::Native);
        $served = 0;

        $loop->run(function () use ($loop, $pairs, &$served): void {
            foreach ($pairs as [$near]) {
                $loop->spawn(function () use ($loop, $near, &$served): void {
                    $loop->awaitReadable(
                        $near,
                        self::TIMEOUT,
                    );
                    $served += self::read($near) === 'x' ? 1 : 0;
                });
            }
            $loop->sleep(0.01);
            $this->writeToAll($pairs);
        });

        self::assertSame(
            self::PAIRS,
            $served,
        );
    }

    /**
     * @return list<array{resource, resource}>
     */
    private function streamPairs(): array
    {
        $pairs = [];
        for ($i = 0; $i < self::PAIRS; $i++) {
            $pair = self::tryStreamPair();
            if ($pair === null) {
                self::markTestSkipped('The system does not allow enough open files.');
            }
            $pairs[] = $pair;
        }

        return $pairs;
    }

    /**
     * @param list<array{resource, resource}> $pairs
     */
    private function writeToAll(array $pairs): void
    {
        foreach ($pairs as [, $far]) {
            self::write(
                $far,
                'x',
            );
        }
    }
}
