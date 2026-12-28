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

use Closure;
use ErrorException;
use Fiber;
use FiberError;
use FreeDSx\EventLoop\Channel;
use FreeDSx\EventLoop\EventLoop;
use FreeDSx\EventLoop\Exception\ChannelClosedException;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\TaskNotStartedException;
use FreeDSx\EventLoop\Poller\PollerType;
use FreeDSx\EventLoop\TaskGroup;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\TestCase;
use Tests\Support\FreeDSx\EventLoop\StreamPairsTrait;
use Tests\Support\FreeDSx\EventLoop\TaskMemoryTrait;
use Throwable;

use function array_keys;
use function error_reporting;
use function fclose;
use function hrtime;
use function pclose;
use function pcntl_alarm;
use function pcntl_async_signals;
use function pcntl_fork;
use function pcntl_signal;
use function pcntl_signal_dispatch;
use function pcntl_waitpid;
use function popen;
use function posix_getpid;
use function posix_kill;
use function restore_error_handler;
use function set_error_handler;
use function stream_set_blocking;
use function stream_socket_server;
use function usleep;

use const SIG_DFL;
use const SIGALRM;
use const SIGKILL;
use const SIGUSR1;

#[RequiresPhpExtension('pcntl')]
#[RequiresPhpExtension('posix')]
final class ProcessTest extends TestCase
{
    use StreamPairsTrait;
    use TaskMemoryTrait;

    private const TIMEOUT = 10.0;

    protected function tearDown(): void
    {
        pcntl_alarm(0);
        foreach ([SIGALRM, SIGUSR1] as $signal) {
            pcntl_signal(
                $signal,
                SIG_DFL,
            );
        }
        pcntl_async_signals(false);
    }

    #[DataProvider('pollerProvider')]
    public function testASignalDuringAWaitDoesNotEndIt(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $hasFired = false;
        $received = null;
        $this->onAlarm(function () use (&$hasFired): void {
            $hasFired = true;
        });

        $loop->run(function () use ($loop, $near, $far, &$received): void {
            $loop->spawn(function () use ($loop, $far): void {
                $loop->sleep(1.2);
                self::write(
                    $far,
                    'after',
                );
            });
            $loop->awaitReadable($near);
            $received = self::read($near);
        });

        self::assertSame(
            [true, 'after'],
            [$hasFired, $received],
        );
    }

    #[DataProvider('pollerProvider')]
    public function testASignalDoesNotEndAWaitWhenTheApplicationThrowsPhpErrors(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $received = null;
        $this->onAlarm(static fn() => self::write(
            $far,
            'from the signal handler',
        ));
        set_error_handler(static fn(
            int $level,
            string $message,
        ): never => throw new ErrorException($message));

        try {
            $loop->run(function () use ($loop, $near, &$received): void {
                $loop->awaitReadable($near);
                $received = self::read($near);
            });
        } finally {
            restore_error_handler();
        }

        self::assertSame(
            'from the signal handler',
            $received,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testManySignalsAtOnceDoNotStopTheLoop(PollerType $pollerType): void
    {
        $pairs = [];
        for ($i = 0; $i < 50; $i++) {
            $pairs[] = self::streamPair();
        }
        $listener = stream_socket_server('tcp://127.0.0.1:0');
        self::assertNotFalse($listener);
        $loop = EventLoop::create($pollerType);
        $signals = 0;
        pcntl_async_signals(true);
        pcntl_signal(
            SIGUSR1,
            function () use (&$signals): void {
                $signals++;
            },
        );
        $children = [
            $this->sendSignalsFor(0.3),
            $this->sendSignalsFor(0.3),
        ];
        $waits = 0;

        try {
            $loop->run(function () use ($loop, $pairs, $listener, &$waits): void {
                foreach ($pairs as [$near]) {
                    $loop->spawn(static fn() => $loop->awaitReadable(
                        $near,
                        0.3,
                    ));
                }
                $end = hrtime(true) + 300_000_000;
                while (hrtime(true) < $end) {
                    $loop->awaitReadable(
                        $listener,
                        0,
                    );
                    $loop->release($listener);
                    $waits++;
                }
            });
        } finally {
            foreach ($children as $child) {
                pcntl_waitpid(
                    $child,
                    $status,
                );
            }
        }

        self::assertGreaterThan(
            100,
            $signals,
        );
        self::assertGreaterThan(
            100,
            $waits,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testARefusedWaitOnAStreamInASignalHandlerDoesNotAffectTheTask(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $isRefused = false;
        $received = null;

        $loop->run(function () use ($loop, $near, $far, &$isRefused, &$received): void {
            $isRefused = $this->isRefusedInASignalHandler(static fn() => $loop->awaitReadable(
                $near,
                0.001,
            ));
            $loop->spawn(function () use ($loop, $far): void {
                $loop->sleep(0.02);
                self::write(
                    $far,
                    'data',
                );
            });
            $loop->awaitReadable($near);
            $received = self::read($near);
        });

        self::assertSame(
            [true, 'data'],
            [$isRefused, $received],
        );
    }

    public function testARefusedPopInASignalHandlerDoesNotTakeAValue(): void
    {
        $loop = EventLoop::create();
        $channel = new Channel($loop);
        $isRefused = false;

        $loop->run(function () use ($loop, $channel, &$isRefused): void {
            $isRefused = $this->isRefusedInASignalHandler(static fn() => $channel->pop());
            $loop->spawn(static fn() => $channel->push('kept'));
            $loop->sleep(0.001);
        });

        self::assertTrue($isRefused);
        self::assertSame(
            'kept',
            $channel->pop(),
        );
    }

    public function testARefusedWaitForAGroupInASignalHandlerDoesNotEndALaterWait(): void
    {
        $loop = EventLoop::create();
        $group = new TaskGroup($loop);
        $isRefused = false;
        $value = null;

        $loop->run(function () use ($loop, $group, &$isRefused, &$value): void {
            $channel = new Channel($loop);
            $group->spawn(static fn() => $loop->sleep(0.001));
            $isRefused = $this->isRefusedInASignalHandler(static fn() => $group->wait());
            $loop->spawn(static function () use ($loop, $channel): void {
                $loop->sleep(0.02);
                $channel->push('value');
            });
            $value = $channel->pop();
        });

        self::assertSame(
            [true, 'value'],
            [$isRefused, $value],
        );
    }

    #[DataProvider('pollerProvider')]
    public function testTheEndOfAProcessEndsAWaitToReadItsOutput(PollerType $pollerType): void
    {
        $process = popen(
            'exit',
            'r',
        );
        self::assertNotFalse($process);
        stream_set_blocking(
            $process,
            false,
        );
        $loop = EventLoop::create($pollerType);
        $isReady = false;

        $loop->run(function () use ($loop, $process, &$isReady): void {
            $isReady = $loop->awaitReadable(
                $process,
                self::TIMEOUT,
            );
            $loop->release($process);
        });
        pclose($process);

        self::assertTrue($isReady);
    }

    #[DataProvider('pollerProvider')]
    public function testAForkedChildThatClosesAStreamDoesNotEndTheWaitOfItsParent(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $isReady = false;

        $loop->run(function () use ($loop, $near, $far, &$isReady): void {
            $loop->spawn(function () use ($loop, $near, $far): void {
                $child = pcntl_fork();
                if ($child === 0) {
                    $loop->release($near);
                    fclose($near);
                    $this->endWithoutShutdown();
                }
                pcntl_waitpid(
                    $child,
                    $status,
                );
                self::write(
                    $far,
                    'data',
                );
            });
            $isReady = $loop->awaitReadable(
                $near,
                1.0,
            );
        });

        self::assertTrue($isReady);
    }

    #[DataProvider('pollerProvider')]
    public function testASignalHandlerCanEndAWaitAtOnceByClosingAChannel(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $stop = new Channel($loop);
        $isStopped = false;
        $closedAt = 0;
        $delay = 0;
        $this->onAlarm(static function () use ($stop, &$closedAt): void {
            $closedAt = hrtime(true);
            $stop->close();
        });

        $loop->run(function () use ($loop, $stop, $near, $far, &$isStopped, &$closedAt, &$delay): void {
            $loop->spawn(static fn() => $loop->awaitReadable($near));
            try {
                $stop->pop(self::TIMEOUT);
            } catch (ChannelClosedException) {
                $isStopped = true;
                $delay = hrtime(true) - $closedAt;
            }
            self::write(
                $far,
                'done',
            );
        });

        self::assertTrue($isStopped);
        self::assertLessThan(
            500_000_000,
            $delay,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testASignalHandlerCanStartATaskDuringAWait(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $received = null;
        $this->onAlarm(static fn() => $loop->spawn(static function () use ($loop, $far): void {
            $loop->sleep(0.001);
            self::write(
                $far,
                'from the task',
            );
        }));

        $loop->run(function () use ($loop, $near, &$received): void {
            $loop->awaitReadable(
                $near,
                self::TIMEOUT,
            );
            $received = self::read($near);
        });

        self::assertSame(
            'from the task',
            $received,
        );
    }

    public function testASignalIsHandledOnceTheRunningTaskPauses(): void
    {
        $loop = EventLoop::create();
        $handled = 0;
        $seen = [];
        $this->onUserSignal(static function () use (&$handled): void {
            $handled++;
        });

        $loop->run(static function () use ($loop, &$handled, &$seen): void {
            posix_kill(
                posix_getpid(),
                SIGUSR1,
            );
            $seen[] = $handled;
            $loop->sleep(0);
            $seen[] = $handled;
        });

        self::assertSame(
            [0, 1],
            $seen,
        );
    }

    public function testASignalFromTheLastTaskToRunStillWakesAWaitingOne(): void
    {
        $loop = EventLoop::create();
        $stop = new Channel($loop);
        $isStopped = false;
        $this->onUserSignal($stop->close(...));

        $loop->run(static function () use ($loop, $stop, &$isStopped): void {
            $loop->spawn(static fn() => posix_kill(
                posix_getpid(),
                SIGUSR1,
            ));
            try {
                $stop->pop();
            } catch (ChannelClosedException) {
                $isStopped = true;
            }
        });

        self::assertTrue($isStopped);
    }

    #[DataProvider('pollerProvider')]
    public function testASignalDuringAWaitIsHandledWithoutAsynchronousSignals(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $stop = new Channel($loop);
        $isStopped = false;
        $this->onAlarm($stop->close(...));
        pcntl_async_signals(false);

        $loop->run(static function () use ($loop, $stop, $near, $far, &$isStopped): void {
            $loop->spawn(static fn() => $loop->awaitReadable($near));
            try {
                $stop->pop(self::TIMEOUT);
            } catch (ChannelClosedException) {
                $isStopped = true;
            }
            self::write(
                $far,
                'done',
            );
        });

        self::assertTrue($isStopped);
    }

    /**
     * @return array<string, array{Closure(): mixed, class-string<Throwable>}>
     */
    public static function failingHandlerProvider(): array
    {
        return [
            'an exception' => [
                static fn() => throw new LogicException('Failed.'),
                LogicException::class,
            ],
            'a wait' => [
                static fn() => Fiber::suspend(),
                FiberError::class,
            ],
        ];
    }

    /**
     * @param Closure(): mixed $handler
     * @param class-string<Throwable> $expected
     */
    #[DataProvider('failingHandlerProvider')]
    public function testAFailureOfASignalHandlerKeepsItsClassWhileATaskIsStarted(
        Closure $handler,
        string $expected,
    ): void {
        $loop = EventLoop::create();
        /** @var bool $isStarting */
        $isStarting = false;
        $failures = [];
        pcntl_async_signals(true);
        pcntl_signal(
            SIGUSR1,
            static function () use ($handler, &$isStarting): void {
                if ($isStarting) {
                    $isStarting = false;
                    $handler();
                }
            },
        );
        $child = $this->sendSignalsFor(0.3);

        try {
            $loop->run(static function () use ($loop, &$isStarting, &$failures): void {
                $end = hrtime(true) + 300_000_000;
                while (hrtime(true) < $end) {
                    try {
                        $isStarting = true;
                        $loop->spawn(static fn() => null);
                        $isStarting = false;
                    } catch (Throwable $e) {
                        $failures[$e::class] = true;
                    }
                    $loop->sleep(0);
                }
            });
        } finally {
            pcntl_waitpid(
                $child,
                $status,
            );
        }

        self::assertSame(
            [$expected],
            array_keys($failures),
        );
    }

    public function testATaskOfASignalHandlerStopsTheLoopWhenItsFirstTurnFindsNoMemory(): void
    {
        $loop = EventLoop::create();
        $isRefused = true;
        $hasStopped = false;

        try {
            $loop->run(function () use ($loop, &$isRefused): void {
                self::withoutMemoryForTasks(function () use ($loop, &$isRefused): void {
                    $isRefused = $this->isRefusedInASignalHandler(
                        static fn() => $loop->spawn(static fn() => null),
                    );
                    $loop->sleep(0);
                });
            });
        } catch (TaskNotStartedException) {
            $hasStopped = true;
        }

        self::assertSame(
            [false, true],
            [$isRefused, $hasStopped],
        );
    }

    #[DataProvider('pollerProvider')]
    public function testErrorsOfASignalHandlerAreReportedAsUsual(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $reported = null;
        $this->onAlarm(static function () use ($far, &$reported): void {
            $reported = error_reporting();
            self::write(
                $far,
                'done',
            );
        });

        $loop->run(static fn() => $loop->awaitReadable(
            $near,
            self::TIMEOUT,
        ));

        self::assertSame(
            error_reporting(),
            $reported,
        );
    }

    #[DataProvider('pollerProvider')]
    public function testAChildThatRunsTheSameLoopDoesNotDisturbItsParent(PollerType $pollerType): void
    {
        [$near, $far] = self::streamPair();
        $loop = EventLoop::create($pollerType);
        $isReady = false;

        $child = pcntl_fork();
        if ($child === 0) {
            $loop->run(function () use ($loop, $near): void {
                $loop->awaitReadable(
                    $near,
                    0.001,
                );
                $loop->release($near);
            });
            $this->endWithoutShutdown();
        }

        $loop->run(function () use ($loop, $near, $far, $child, &$isReady): void {
            $loop->spawn(function () use ($loop, $far, $child): void {
                $loop->sleep(0.001);
                pcntl_waitpid(
                    $child,
                    $status,
                );
                self::write(
                    $far,
                    'parent',
                );
            });
            $isReady = $loop->awaitReadable(
                $near,
                self::TIMEOUT,
            );
        });

        self::assertTrue($isReady);
    }

    private function isRefusedInASignalHandler(Closure $wait): bool
    {
        $isRefused = false;
        pcntl_async_signals(true);
        pcntl_signal(
            SIGUSR1,
            static function () use ($wait, &$isRefused): void {
                try {
                    $wait();
                } catch (EventLoopException) {
                    $isRefused = true;
                }
            },
        );
        posix_kill(
            posix_getpid(),
            SIGUSR1,
        );
        pcntl_signal_dispatch();

        return $isRefused;
    }

    private function sendSignalsFor(float $seconds): int
    {
        $parent = posix_getpid();
        $child = pcntl_fork();
        if ($child !== 0) {
            return $child;
        }

        $end = hrtime(true) + (int) ($seconds * 1_000_000_000);
        while (hrtime(true) < $end) {
            posix_kill(
                $parent,
                SIGUSR1,
            );
            usleep(20);
        }
        $this->endWithoutShutdown();
    }

    private function onUserSignal(Closure $handler): void
    {
        pcntl_signal(
            SIGUSR1,
            static fn() => $handler(),
        );
    }

    private function onAlarm(Closure $handler): void
    {
        pcntl_async_signals(true);
        pcntl_signal(
            SIGALRM,
            static fn() => $handler(),
        );
        pcntl_alarm(1);
        // The signal has to arrive in the middle of a poll.
        usleep(300_000);
    }

    private function endWithoutShutdown(): never
    {
        posix_kill(
            posix_getpid(),
            SIGKILL,
        );

        exit;
    }
}
