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

namespace Tests\Unit\FreeDSx\EventLoop;

use Closure;
use FreeDSx\EventLoop\Channel;
use FreeDSx\EventLoop\EventLoop;
use FreeDSx\EventLoop\Exception\TaskNotStartedException;
use FreeDSx\EventLoop\TaskGroup;
use LogicException;
use PHPUnit\Framework\TestCase;
use Tests\Support\FreeDSx\EventLoop\TaskMemoryTrait;

use function usleep;

final class TaskGroupTest extends TestCase
{
    use TaskMemoryTrait;

    private EventLoop $loop;

    private TaskGroup $subject;

    protected function setUp(): void
    {
        $this->loop = EventLoop::create();
        $this->subject = new TaskGroup($this->loop);
    }

    public function test_it_waits_for_all_of_its_tasks(): void
    {
        $ended = 0;
        $endedAfterWait = 0;

        $this->loop->run(function () use (&$ended, &$endedAfterWait): void {
            foreach ([0.001, 0.01, 0.005] as $seconds) {
                $this->subject->spawn(function () use (&$ended, $seconds): void {
                    $this->loop->sleep($seconds);
                    $ended++;
                });
            }
            self::assertTrue($this->subject->wait());
            $endedAfterWait = $ended;
        });

        self::assertSame(
            3,
            $endedAfterWait,
        );
    }

    public function test_it_does_not_wait_for_tasks_outside_the_group(): void
    {
        $hasEnded = false;

        $this->loop->run(function () use (&$hasEnded): void {
            $afterwards = new Channel($this->loop);
            $this->loop->spawn(static fn() => $afterwards->pop());
            $this->subject->spawn(fn() => $this->loop->sleep(0));
            $hasEnded = $this->subject->wait();
            $afterwards->push(true);
        });

        self::assertTrue($hasEnded);
    }

    public function test_it_does_not_wait_for_a_task_that_never_began(): void
    {
        $hasEnded = false;
        try {
            $this->loop->run(function (): void {
                $this->subject->spawn(static fn() => null);

                throw new LogicException('Failed.');
            });
        } catch (LogicException) {
        }

        $this->loop->run(function () use (&$hasEnded): void {
            $hasEnded = $this->subject->wait();
        });

        self::assertTrue($hasEnded);
    }

    public function test_the_wait_gives_up_after_the_timeout_and_can_be_repeated(): void
    {
        $outcomes = [];

        $this->loop->run(function () use (&$outcomes): void {
            $this->subject->spawn(fn() => $this->loop->sleep(0.02));
            $outcomes[] = $this->subject->wait(0.001);
            $outcomes[] = $this->subject->wait();
        });

        self::assertSame(
            [false, true],
            $outcomes,
        );
    }

    public function test_it_also_waits_for_a_task_that_joins_right_after_the_last_one_ended(): void
    {
        $hasEnded = false;
        $hadEndedAfterWait = false;

        $this->loop->run(function () use (&$hasEnded, &$hadEndedAfterWait): void {
            $this->subject->spawn(static fn() => null);
            $this->joinLate(function () use (&$hasEnded): void {
                $this->loop->sleep(0.005);
                $hasEnded = true;
            });
            $this->subject->wait();
            $hadEndedAfterWait = $hasEnded;
        });

        self::assertTrue($hadEndedAfterWait);
    }

    public function test_a_task_that_joins_late_does_not_extend_the_timeout(): void
    {
        $hasEnded = true;

        $this->loop->run(function () use (&$hasEnded): void {
            $this->subject->spawn(static fn() => usleep(20_000));
            $this->joinLate(fn() => $this->loop->sleep(0.005));
            $hasEnded = $this->subject->wait(0.01);
        });

        self::assertFalse($hasEnded);
    }

    public function test_it_does_not_wait_for_a_task_that_was_refused(): void
    {
        $isRefused = false;
        $hasWaited = false;

        $this->loop->run(function () use (&$isRefused, &$hasWaited): void {
            self::withoutMemoryForTasks(function () use (&$isRefused): void {
                try {
                    $this->subject->spawn(static fn() => null);
                } catch (TaskNotStartedException) {
                    $isRefused = true;
                }
            });
            $hasWaited = $this->subject->wait();
        });

        self::assertSame(
            [true, true],
            [$isRefused, $hasWaited],
        );
    }

    public function test_there_is_nothing_to_wait_for_without_tasks(): void
    {
        self::assertTrue($this->subject->wait());
    }

    public function test_several_tasks_can_wait_for_the_same_group(): void
    {
        $woken = 0;

        $this->loop->run(function () use (&$woken): void {
            $this->subject->spawn(fn() => $this->loop->sleep(0.005));
            foreach ([1, 2] as $ignored) {
                $this->loop->spawn(function () use (&$woken): void {
                    $this->subject->wait();
                    $woken++;
                });
            }
        });

        self::assertSame(
            2,
            $woken,
        );
    }

    public function test_an_exception_that_leaves_one_of_its_tasks_stops_the_loop(): void
    {
        $this->expectException(LogicException::class);

        $this->loop->run(function (): void {
            $this->subject->spawn(static fn() => throw new LogicException('Failed.'));
            $this->subject->wait();
        });
    }

    private function joinLate(Closure $task): void
    {
        $this->loop->spawn(fn() => $this->subject->spawn($task));
    }
}
