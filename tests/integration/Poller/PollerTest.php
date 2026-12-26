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

namespace Tests\Integration\FreeDSx\EventLoop\Poller;

use FreeDSx\EventLoop\Exception\TooManyStreamsException;
use FreeDSx\EventLoop\Poller\Interest;
use FreeDSx\EventLoop\Poller\PollerType;
use FreeDSx\EventLoop\Poller\SelectPoller;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Support\FreeDSx\EventLoop\StreamPairsTrait;

use function feof;
use function get_resource_id;
use function memory_get_usage;

final class PollerTest extends TestCase
{
    use StreamPairsTrait;

    #[DataProvider('pollerProvider')]
    public function testAReadyStreamIsReportedOnceForEachTimeItIsWatched(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $id = get_resource_id($near);
        $poller = $pollerType->open();
        self::write(
            $far,
            'data',
        );
        self::awaitArrival($near);

        $poller->watch(
            $near,
            Interest::Read,
        );
        $reports = [
            $poller->poll(0),
            $poller->poll(0),
        ];
        $poller->watch(
            $near,
            Interest::Read,
        );
        $reports[] = $poller->poll(0);

        self::assertSame(
            [[[$id, Interest::Read]], [], [[$id, Interest::Read]]],
            $reports,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAStreamThatIsNoLongerWatchedIsNotReported(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $poller = $pollerType->open();
        $poller->watch(
            $near,
            Interest::Read,
        );
        $poller->unwatch(
            get_resource_id($near),
            Interest::Read,
        );
        self::write(
            $far,
            'data',
        );
        self::awaitArrival($near);

        self::assertSame(
            [],
            $poller->poll(0),
        );
    }

    #[DataProvider('pollerProvider')]
    public function testOnlyTheInterestThatIsWatchedIsReported(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $poller = $pollerType->open();
        self::write(
            $far,
            'data',
        );
        self::awaitArrival($near);
        $poller->watch(
            $near,
            Interest::Read,
        );
        $poller->watch(
            $near,
            Interest::Write,
        );
        $poller->unwatch(
            get_resource_id($near),
            Interest::Read,
        );

        self::assertSame(
            [[get_resource_id($near), Interest::Write]],
            $poller->poll(0),
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAForgottenStreamIsNeitherReportedNorKeptOpen(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $poller = $pollerType->open();
        $poller->watch(
            $near,
            Interest::Read,
        );
        self::write(
            $far,
            'data',
        );
        self::awaitArrival($near);

        $poller->forget(get_resource_id($near));
        $reports = $poller->poll(0);
        unset($near);
        self::awaitArrival($far);
        self::read($far);

        self::assertSame(
            [],
            $reports,
        );
        self::assertTrue(feof($far));
    }

    #[DataProvider('pollerProvider')]
    public function testForgottenStreamsLeaveNothingBehind(PollerType $pollerType): void
    {
        $poller = $pollerType->open();
        $comeAndGo = static function (int $times) use ($poller): void {
            for ($i = 0; $i < $times; $i++) {
                [$near] = self::streamPair();
                $poller->watch(
                    $near,
                    Interest::Read,
                );
                $poller->forget(get_resource_id($near));
            }
        };
        $comeAndGo(10);
        $before = memory_get_usage();

        $comeAndGo(3_000);

        self::assertLessThan(
            50_000,
            memory_get_usage() - $before,
        );
    }

    public function testSelectRefusesMoreStreamsThanItsLimit(): void
    {
        $poller = new SelectPoller(2);
        $streams = [
            ...self::streamPair(),
            ...self::streamPair(),
        ];

        $this->expectException(TooManyStreamsException::class);
        $this->expectExceptionMessage('No more than 2 streams');

        foreach ($streams as $stream) {
            $poller->watch(
                $stream,
                Interest::Read,
            );
        }
    }
}
