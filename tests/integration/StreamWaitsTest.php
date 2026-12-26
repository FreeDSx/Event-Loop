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

use Fiber;
use FreeDSx\EventLoop\Channel;
use FreeDSx\EventLoop\EventLoop;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\StreamReleasedException;
use FreeDSx\EventLoop\Poller\PollerType;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Support\FreeDSx\EventLoop\StreamPairsTrait;

use function fclose;
use function feof;
use function fopen;
use function getrusage;
use function hrtime;
use function str_repeat;
use function stream_socket_client;
use function stream_socket_get_name;
use function stream_socket_server;
use function strlen;
use function substr;
use function usleep;

use const STREAM_CLIENT_ASYNC_CONNECT;
use const STREAM_CLIENT_CONNECT;

final class StreamWaitsTest extends TestCase
{
    use StreamPairsTrait;

    private const TIMEOUT = 5.0;

    #[DataProvider('pollerProvider')]
    public function testAWaitToReadEndsWhenDataArrives(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $received = null;

        $loop->run(function () use ($loop, $near, $far, &$received): void {
            $loop->spawn(function () use ($loop, $far): void {
                $loop->sleep(0.005);
                self::write(
                    $far,
                    'hello',
                );
            });
            self::assertTrue($loop->awaitReadable($near));
            $received = self::read($near);
        });

        self::assertSame(
            'hello',
            $received,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAWaitToReadEndsWhenThePeerCloses(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $isReady = false;

        $loop->run(function () use ($loop, $near, $far, &$isReady): void {
            $loop->spawn(static fn() => fclose($far));
            $isReady = $loop->awaitReadable(
                $near,
                self::TIMEOUT,
            );
        });

        self::assertTrue($isReady);
        self::assertSame(
            '',
            self::read($near),
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAWaitGivesUpAfterTheTimeout(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $isReady = true;
        $started = hrtime(true);

        $loop->run(function () use ($loop, $near, &$isReady): void {
            $isReady = $loop->awaitReadable(
                $near,
                0.02,
            );
        });

        self::assertFalse($isReady);
        self::assertGreaterThanOrEqual(
            20_000_000,
            hrtime(true) - $started,
        );
        fclose($far);
    }

    #[DataProvider('pollerProvider')]
    public function testDataThatArrivesAfterATimeoutIsFoundByTheNextWait(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $outcomes = [];

        $loop->run(function () use ($loop, $near, $far, &$outcomes): void {
            $outcomes[] = $loop->awaitReadable(
                $near,
                0.001,
            );
            self::write(
                $far,
                'late',
            );
            $loop->sleep(0.005);
            $outcomes[] = $loop->awaitReadable(
                $near,
                self::TIMEOUT,
            );
            $outcomes[] = self::read($near);
        });

        self::assertSame(
            [false, true, 'late'],
            $outcomes,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAWaitToWriteEndsWhenThePeerHasRead(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $data = str_repeat(
            'x',
            4_000_000,
        );
        $received = 0;

        $loop->run(function () use ($loop, $near, $far, $data, &$received): void {
            $loop->spawn(function () use ($loop, $far, &$received): void {
                while ($received < 4_000_000) {
                    $loop->awaitReadable($far);
                    $received += strlen(self::read($far));
                }
            });
            while ($data !== '') {
                self::assertTrue($loop->awaitWritable(
                    $near,
                    self::TIMEOUT,
                ));
                $written = self::write(
                    $near,
                    $data,
                );
                $data = substr(
                    $data,
                    $written,
                );
            }
        });

        self::assertSame(
            4_000_000,
            $received,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testOneTaskCanReadAStreamWhileAnotherWritesToIt(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $received = [];

        $loop->run(function () use ($loop, $near, $far, &$received): void {
            $loop->spawn(function () use ($loop, $near, &$received): void {
                $loop->awaitReadable($near);
                $received['near'] = self::read($near);
            });
            $loop->spawn(function () use ($loop, $near): void {
                $loop->awaitWritable($near);
                self::write(
                    $near,
                    'ping',
                );
            });
            $loop->awaitReadable($far);
            $received['far'] = self::read($far);
            self::write(
                $far,
                'pong',
            );
        });

        self::assertSame(
            ['far' => 'ping', 'near' => 'pong'],
            $received,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testTwoTasksCannotWaitToReadTheSameStream(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);

        $this->expectException(EventLoopException::class);
        $this->expectExceptionMessage('Another task already waits on this stream.');

        $loop->run(function () use ($loop, $near, $far): void {
            $loop->spawn(static fn() => $loop->awaitReadable($near));
            $loop->awaitReadable($near);
            fclose($far);
        });
    }

    #[DataProvider('pollerProvider')]
    public function testReleasingAStreamEndsTheWaitsOnIt(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $isReleased = false;

        $loop->run(function () use ($loop, $near, &$isReleased): void {
            $loop->spawn(function () use ($loop, $near): void {
                $loop->release($near);
                fclose($near);
            });
            try {
                $loop->awaitReadable($near);
            } catch (StreamReleasedException) {
                $isReleased = true;
            }
            $loop->sleep(0.005);
        });

        self::assertTrue($isReleased);
        fclose($far);
    }

    #[DataProvider('pollerProvider')]
    public function testReleasingAStreamEndsAWaitToWriteToIt(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $data = str_repeat(
            'x',
            100_000,
        );
        do {
            $written = self::write(
                $near,
                $data,
            );
        } while ($written > 0);

        $this->expectException(StreamReleasedException::class);

        $loop->run(function () use ($loop, $near, $far): void {
            $loop->spawn(static fn() => $loop->release($near));
            $loop->awaitWritable($near);
            fclose($far);
        });
    }

    #[DataProvider('pollerProvider')]
    public function testAReleasedStreamIsNotKeptOpen(PollerType $pollerType): void
    {
        $loop = EventLoop::create($pollerType);
        $isClosed = false;

        $loop->run(function () use ($loop, &$isClosed): void {
            [$near, $far] = self::streamPair();
            $loop->awaitReadable(
                $near,
                0.001,
            );
            $loop->release($near);
            unset($near);
            self::awaitArrival($far);
            self::read($far);
            $isClosed = feof($far);
        });

        self::assertTrue($isClosed);
    }

    #[DataProvider('pollerProvider')]
    public function testAStreamReleasedJustAfterItsDataArrivedCountsAsReleased(PollerType $pollerType): void
    {
        $pairs = [
            self::streamPair(),
            self::streamPair(),
        ];
        $loop = EventLoop::create($pollerType);
        $outcomes = [];

        $loop->run(function () use ($loop, $pairs, &$outcomes): void {
            $this->releaseEachOther(
                $loop,
                $pairs,
                null,
                $outcomes,
            );
            $loop->sleep(0);
            foreach ($pairs as [, $far]) {
                self::write(
                    $far,
                    'data',
                );
            }
        });

        self::assertSame(
            ['ended', 'released'],
            $outcomes,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAStreamReleasedJustAfterItsTimeoutCountsAsReleased(PollerType $pollerType): void
    {
        $pairs = [
            self::streamPair(),
            self::streamPair(),
        ];
        $loop = EventLoop::create($pollerType);
        $outcomes = [];

        $loop->run(function () use ($loop, $pairs, &$outcomes): void {
            $this->releaseEachOther(
                $loop,
                $pairs,
                0.001,
                $outcomes,
            );
            $loop->sleep(0);
            self::blockUntilBothAreDue();
        });

        self::assertSame(
            ['ended', 'released'],
            $outcomes,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAStoppedLoopLeavesNoWaitsBehind(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $isReady = false;
        $heldFiber = null;
        try {
            $loop->run(function () use ($loop, $near, &$heldFiber): void {
                $loop->spawn(static function () use ($loop, $near, &$heldFiber): void {
                    $heldFiber = Fiber::getCurrent();
                    $loop->awaitReadable($near);
                });
                $loop->sleep(0);

                throw new LogicException('Failed.');
            });
        } catch (LogicException) {
        }

        self::write(
            $far,
            'data',
        );
        $loop->run(function () use ($loop, $near, &$isReady): void {
            $isReady = $loop->awaitReadable(
                $near,
                self::TIMEOUT,
            );
        });

        self::assertTrue($isReady);
    }

    #[DataProvider('pollerProvider')]
    public function testARefusedConnectionEndsTheWaitToWrite(PollerType $pollerType): void
    {
        $server = stream_socket_server('tcp://127.0.0.1:0');
        self::assertNotFalse($server);
        $address = (string) stream_socket_get_name(
            $server,
            false,
        );
        fclose($server);
        $client = @stream_socket_client(
            "tcp://$address",
            $code,
            $message,
            self::TIMEOUT,
            STREAM_CLIENT_CONNECT | STREAM_CLIENT_ASYNC_CONNECT,
        );
        if ($client === false) {
            self::markTestSkipped('The system refused the connection at once.');
        }
        $loop = EventLoop::create($pollerType);
        $isReady = false;

        $loop->run(function () use ($loop, $client, &$isReady): void {
            $isReady = $loop->awaitWritable(
                $client,
                self::TIMEOUT,
            );
        });

        self::assertTrue($isReady);
    }

    #[DataProvider('pollerProvider')]
    public function testTheOnlyStreamClosedWithoutAReleaseDoesNotStopTheLoop(PollerType $pollerType): void
    {
        [$closed, $peer] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $hasGoneOn = false;

        $loop->run(function () use ($loop, $closed, &$hasGoneOn): void {
            $loop->spawn(static fn() => fclose($closed));
            $loop->awaitReadable(
                $closed,
                0.01,
            );
            $loop->sleep(0.001);
            $hasGoneOn = true;
        });

        self::assertTrue($hasGoneOn);
        fclose($peer);
    }

    #[DataProvider('pollerProvider')]
    public function testAStreamThatIsAlreadyClosedIsRefused(PollerType $pollerType): void
    {
        [$closed] = self::streamPair();
        fclose($closed);
        $loop = EventLoop::create($pollerType);

        $this->expectException(EventLoopException::class);
        $this->expectExceptionMessage('The stream cannot be waited on.');

        $loop->run(static fn() => $loop->awaitReadable($closed));
    }

    #[DataProvider('pollerProvider')]
    public function testAStreamClosedWithoutAReleaseDoesNotAffectTheOthers(PollerType $pollerType): void
    {
        [$closed, $peer] = self::streamPair();
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $received = null;

        $loop->run(function () use ($loop, $closed, $near, $far, &$received): void {
            $loop->spawn(static fn() => $loop->awaitReadable(
                $closed,
                0.05,
            ));
            $loop->spawn(function () use ($loop, $closed, $far): void {
                fclose($closed);
                $loop->sleep(0.01);
                self::write(
                    $far,
                    'hello',
                );
            });
            $loop->awaitReadable($near);
            $received = self::read($near);
        });

        self::assertSame(
            'hello',
            $received,
        );
        fclose($peer);
    }

    #[DataProvider('pollerProvider')]
    public function testAStreamThatIsNoConnectionIsRefused(PollerType $pollerType): void
    {
        $stream = fopen(
            'php://memory',
            'r+',
        );
        self::assertNotFalse($stream);
        $loop = EventLoop::create($pollerType);

        $this->expectException(EventLoopException::class);
        $this->expectExceptionMessage('The stream cannot be waited on.');

        $loop->run(static fn() => $loop->awaitReadable($stream));
    }

    #[DataProvider('pollerProvider')]
    public function testAStreamNobodyWaitsOnDoesNotKeepTheLoopBusy(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $usage = 0.0;

        $loop->run(function () use ($loop, $near, $far, &$usage): void {
            self::write(
                $far,
                'first',
            );
            $loop->awaitReadable($near);
            self::read($near);
            self::write(
                $far,
                'unread',
            );
            $loop->sleep(0.01);
            $before = self::processorSeconds();
            $loop->sleep(0.2);
            $usage = self::processorSeconds() - $before;
        });

        self::assertLessThan(
            0.1,
            $usage,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testABusyStreamDoesNotHoldUpTheOthers(PollerType $pollerType): void
    {
        [$busy, $busyFar] = self::streamPair();
        [$quiet, $quietFar] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $readsBeforeQuiet = 0;

        $loop->run(function () use ($loop, $busy, $busyFar, $quiet, $quietFar, &$readsBeforeQuiet): void {
            self::write(
                $busyFar,
                str_repeat(
                    'x',
                    1_000,
                ),
            );
            self::write(
                $quietFar,
                'y',
            );
            $isServed = false;
            $loop->spawn(function () use ($loop, $quiet, &$isServed): void {
                $loop->awaitReadable($quiet);
                $isServed = true;
            });
            for ($i = 0; $i < 1_000; $i++) {
                $loop->awaitReadable($busy);
                self::read(
                    $busy,
                    1,
                );
                $readsBeforeQuiet += $isServed ? 0 : 1;
            }
        });

        self::assertLessThan(
            10,
            $readsBeforeQuiet,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testTasksThatKeepWakingEachOtherDoNotHoldUpTheStreams(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $roundsBeforeRead = 0;
        self::write(
            $far,
            'x',
        );

        $loop->run(function () use ($loop, $near, &$roundsBeforeRead): void {
            $isServed = false;
            $ping = new Channel($loop);
            $pong = new Channel($loop);
            $loop->spawn(function () use ($loop, $near, &$isServed): void {
                $loop->awaitReadable($near);
                $isServed = true;
            });
            $loop->spawn(static function () use ($ping, $pong): void {
                for ($i = 0; $i < 1_000; $i++) {
                    $pong->push($ping->pop());
                }
            });
            for ($i = 0; $i < 1_000; $i++) {
                $ping->push($i);
                $pong->pop();
                $roundsBeforeRead += $isServed ? 0 : 1;
            }
        });

        self::assertLessThan(
            10,
            $roundsBeforeRead,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testManyStreamsAreServedSideBySide(PollerType $pollerType): void
    {
        $loop = EventLoop::create($pollerType);
        $echoed = 0;

        $loop->run(function () use ($loop, &$echoed): void {
            for ($i = 0; $i < 100; $i++) {
                [$near, $far] = self::streamPair();
                $loop->spawn(function () use ($loop, $far): void {
                    for ($round = 0; $round < 5; $round++) {
                        $loop->awaitReadable($far);
                        self::write(
                            $far,
                            self::read($far),
                        );
                    }
                });
                $loop->spawn(function () use ($loop, $near, $i, &$echoed): void {
                    for ($round = 0; $round < 5; $round++) {
                        self::write(
                            $near,
                            "$i.$round",
                        );
                        $loop->awaitReadable($near);
                        $echoed += self::read($near) === "$i.$round" ? 1 : 0;
                    }
                });
            }
        });

        self::assertSame(
            500,
            $echoed,
        );
    }

    /**
     * @param array{array{resource, resource}, array{resource, resource}} $pairs
     * @param list<string> $outcomes
     */
    private function releaseEachOther(
        EventLoop $loop,
        array $pairs,
        ?float $timeout,
        array &$outcomes,
    ): void {
        foreach ([0, 1] as $own) {
            $loop->spawn(function () use ($loop, $pairs, $own, $timeout, &$outcomes): void {
                try {
                    $loop->awaitReadable(
                        $pairs[$own][0],
                        $timeout,
                    );
                    $outcomes[] = 'ended';
                    $loop->release($pairs[1 - $own][0]);
                    fclose($pairs[1 - $own][0]);
                } catch (StreamReleasedException) {
                    $outcomes[] = 'released';
                }
            });
        }
    }

    private static function blockUntilBothAreDue(): void
    {
        usleep(5_000);
    }

    private static function processorSeconds(): float
    {
        $usage = getrusage();
        self::assertIsArray($usage);

        $seconds = 0.0;
        foreach (['ru_utime', 'ru_stime'] as $kind) {
            $whole = $usage["$kind.tv_sec"];
            $microseconds = $usage["$kind.tv_usec"];
            self::assertIsInt($whole);
            self::assertIsInt($microseconds);
            $seconds += $whole + $microseconds / 1_000_000;
        }

        return $seconds;
    }
}
