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
use Fiber;
use FreeDSx\EventLoop\Channel;
use FreeDSx\EventLoop\EventLoop;
use FreeDSx\EventLoop\Exception\DeadlockException;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\TaskNotStartedException;
use LogicException;
use PHPUnit\Framework\TestCase;
use stdClass;
use Tests\Support\FreeDSx\EventLoop\TaskMemoryTrait;
use WeakMap;

use function hrtime;
use function memory_get_usage;

use const INF;

final class EventLoopTest extends TestCase
{
    use TaskMemoryTrait;

    private const SHORTER_THAN_A_TURN = 5_000_000;

    private EventLoop $subject;

    protected function setUp(): void
    {
        $this->subject = EventLoop::create();
    }

    public function test_it_runs_until_every_task_has_ended(): void
    {
        $ended = [];

        $this->subject->run(function () use (&$ended): void {
            $this->subject->spawn(function () use (&$ended): void {
                $this->subject->sleep(0.005);
                $ended[] = 'task';
            });
            $ended[] = 'main';
        });

        self::assertSame(
            ['main', 'task'],
            $ended,
        );
    }

    public function test_tasks_take_turns_when_they_sleep(): void
    {
        $order = [];

        $this->subject->run(function () use (&$order): void {
            foreach (['a', 'b'] as $name) {
                $this->subject->spawn(function () use (&$order, $name): void {
                    $order[] = $name;
                    $this->subject->sleep(0);
                    $order[] = $name;
                });
            }
        });

        self::assertSame(
            ['a', 'b', 'a', 'b'],
            $order,
        );
    }

    public function test_sleeping_tasks_wake_in_the_order_of_their_deadlines(): void
    {
        $order = [];

        $this->subject->run(function () use (&$order): void {
            foreach ([0.15, 0.05, 0.1] as $seconds) {
                $this->subject->spawn(function () use (&$order, $seconds): void {
                    $this->subject->sleep($seconds);
                    $order[] = $seconds;
                });
            }
        });

        self::assertSame(
            [0.05, 0.1, 0.15],
            $order,
        );
    }

    public function test_a_sleep_lasts_at_least_as_long_as_asked(): void
    {
        $started = hrtime(true);

        $this->subject->run(fn() => $this->subject->sleep(0.02));

        self::assertGreaterThanOrEqual(
            20_000_000,
            hrtime(true) - $started,
        );
    }

    public function test_a_turn_ends_after_a_while(): void
    {
        $isOver = false;

        $this->subject->run(function () use (&$isOver): void {
            $this->useUpTurn();
            $isOver = $this->subject->isTurnOver();
        });

        self::assertTrue($isOver);
    }

    public function test_a_task_has_a_whole_turn_after_another_one_used_up_its_own(): void
    {
        $lasted = 0;

        $this->subject->run(function () use (&$lasted): void {
            $this->useUpTurn();
            $ended = hrtime(true);
            $this->subject->spawn(function () use (&$lasted, $ended): void {
                $this->useUpTurn();
                $lasted = hrtime(true) - $ended;
            });
        });

        self::assertGreaterThanOrEqual(
            self::SHORTER_THAN_A_TURN,
            $lasted,
        );
    }

    public function test_each_task_of_a_round_has_a_whole_turn(): void
    {
        $ended = 0;
        $lasted = 0;

        $this->subject->run(function () use (&$ended, &$lasted): void {
            $this->subject->spawn(function () use (&$ended): void {
                $this->useUpTurn();
                $ended = hrtime(true);
            });
            $this->subject->spawn(function () use (&$ended, &$lasted): void {
                $this->useUpTurn();
                $lasted = hrtime(true) - $ended;
            });
        });

        self::assertGreaterThanOrEqual(
            self::SHORTER_THAN_A_TURN,
            $lasted,
        );
    }

    public function test_a_task_has_a_whole_turn_after_it_let_the_others_run(): void
    {
        $lasted = 0;

        $this->subject->run(function () use (&$lasted): void {
            $this->useUpTurn();
            $ended = hrtime(true);
            $this->subject->sleep(0);
            $this->useUpTurn();
            $lasted = hrtime(true) - $ended;
        });

        self::assertGreaterThanOrEqual(
            self::SHORTER_THAN_A_TURN,
            $lasted,
        );
    }

    public function test_there_is_no_turn_to_end_outside_of_a_task(): void
    {
        $isOver = [];

        $this->subject->run(function () use (&$isOver): void {
            $this->useUpTurn();
            (new Fiber(function () use (&$isOver): void {
                $isOver[] = $this->subject->isTurnOver();
            }))->start();
        });
        $isOver[] = $this->subject->isTurnOver();

        self::assertSame(
            [false, false],
            $isOver,
        );
    }

    public function test_an_endless_timeout_does_not_expire(): void
    {
        $channel = new Channel($this->subject);
        $value = null;

        $this->subject->run(function () use ($channel, &$value): void {
            $this->subject->spawn(function () use ($channel): void {
                $this->subject->sleep(0.005);
                $channel->push('late');
            });
            $value = $channel->pop(INF);
        });

        self::assertSame(
            'late',
            $value,
        );
    }

    public function test_an_exception_that_leaves_a_task_stops_the_loop(): void
    {
        $hasGoneOn = false;
        $message = null;

        try {
            $this->subject->run(function () use (&$hasGoneOn): void {
                $this->subject->spawn(static fn() => throw new LogicException('Failed.'));
                $this->subject->sleep(0.005);
                $hasGoneOn = true;
            });
        } catch (LogicException $e) {
            $message = $e->getMessage();
        }

        self::assertSame(
            ['Failed.', false],
            [$message, $hasGoneOn],
        );
    }

    public function test_the_tasks_left_by_an_exception_still_run_their_finally_blocks(): void
    {
        $hasCleanedUp = false;

        try {
            $this->subject->run(function () use (&$hasCleanedUp): void {
                $this->subject->spawn(function () use (&$hasCleanedUp): void {
                    try {
                        $this->subject->sleep(60);
                    } finally {
                        $hasCleanedUp = true;
                    }
                });
                $this->subject->sleep(0);

                throw new LogicException('Failed.');
            });
        } catch (LogicException) {
        }

        self::assertTrue($hasCleanedUp);
    }

    public function test_a_failure_during_that_clean_up_does_not_hide_the_exception(): void
    {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('The cause.');

        $this->subject->run(function (): void {
            $this->subject->spawn(function (): void {
                try {
                    $this->subject->sleep(60);
                } finally {
                    $this->subject->sleep(1);
                }
            });
            $this->subject->sleep(0);

            throw new LogicException('The cause.');
        });
    }

    public function test_a_task_without_memory_is_refused_and_the_others_go_on(): void
    {
        $hasRun = false;
        $isRefused = false;
        $ended = [];

        $this->subject->run(function () use (&$hasRun, &$isRefused, &$ended): void {
            $this->subject->spawn(function () use (&$ended): void {
                $this->subject->sleep(0);
                $ended[] = 'before';
            });
            self::withoutMemoryForTasks(function () use (&$hasRun, &$isRefused): void {
                try {
                    $this->subject->spawn(static function () use (&$hasRun): void {
                        $hasRun = true;
                    });
                } catch (TaskNotStartedException) {
                    $isRefused = true;
                }
            });
            $this->subject->spawn(static function () use (&$ended): void {
                $ended[] = 'after';
            });
        });

        self::assertSame(
            [true, false],
            [$isRefused, $hasRun],
        );
        self::assertEqualsCanonicalizing(
            ['before', 'after'],
            $ended,
        );
    }

    public function test_it_can_run_again_after_there_was_no_memory_to_start_it(): void
    {
        $hasRun = false;
        $isRefused = false;
        self::withoutMemoryForTasks(function () use (&$isRefused): void {
            try {
                $this->subject->run(static fn() => null);
            } catch (TaskNotStartedException) {
                $isRefused = true;
            }
        });

        $this->subject->run(static function () use (&$hasRun): void {
            $hasRun = true;
        });

        self::assertSame(
            [true, true],
            [$isRefused, $hasRun],
        );
    }

    public function test_a_stopped_loop_does_not_run_the_tasks_that_had_no_turn_yet(): void
    {
        $hasRun = false;

        try {
            $this->subject->run(function () use (&$hasRun): void {
                $this->subject->spawn(static function () use (&$hasRun): void {
                    $hasRun = true;
                });

                throw new LogicException('Failed.');
            });
        } catch (LogicException) {
        }

        self::assertFalse($hasRun);
    }

    public function test_it_can_run_again_after_an_exception(): void
    {
        $hasRun = false;
        try {
            $this->subject->run(static fn() => throw new LogicException('Failed.'));
        } catch (LogicException) {
        }

        $this->subject->run(function () use (&$hasRun): void {
            $this->subject->sleep(0);
            $hasRun = true;
        });

        self::assertTrue($hasRun);
    }

    public function test_a_stopped_loop_leaves_no_timers_behind(): void
    {
        $started = hrtime(true);
        $heldFiber = null;
        try {
            $this->subject->run(function () use (&$heldFiber): void {
                $this->subject->spawn(function () use (&$heldFiber): void {
                    $heldFiber = Fiber::getCurrent();
                    $this->subject->sleep(5);
                });
                $this->subject->sleep(0);

                throw new LogicException('Failed.');
            });
        } catch (LogicException) {
        }

        $this->assertDeadlockWithinASecond(
            $started,
            fn() => (new Channel($this->subject))->pop(),
        );
    }

    public function test_it_cannot_run_again_while_the_tasks_of_a_stopped_loop_clean_up(): void
    {
        $hasRun = false;

        try {
            $this->subject->run(function () use (&$hasRun): void {
                $this->subject->spawn(function () use (&$hasRun): void {
                    try {
                        $this->subject->sleep(60);
                    } finally {
                        $this->subject->run(function () use (&$hasRun): void {
                            $hasRun = true;
                        });
                    }
                });
                $this->subject->sleep(0);

                throw new LogicException('Failed.');
            });
        } catch (LogicException) {
        }

        self::assertFalse($hasRun);
    }

    public function test_it_fails_when_nothing_can_wake_the_tasks_that_are_left(): void
    {
        $this->expectException(DeadlockException::class);

        $this->subject->run(fn() => (new Channel($this->subject))->pop());
    }

    public function test_an_endless_timeout_does_not_count_as_something_that_can_wake_a_task(): void
    {
        $this->expectException(DeadlockException::class);

        $this->subject->run(fn() => (new Channel($this->subject))->pop(INF));
    }

    public function test_it_does_not_wait_for_a_timeout_that_is_over_before_it_fails(): void
    {
        $this->assertDeadlockWithinASecond(
            hrtime(true),
            function (): void {
                $channel = new Channel($this->subject);
                $this->subject->spawn(static fn() => $channel->push('value'));
                $channel->pop(5);
                $channel->pop();
            },
        );
    }

    public function test_it_cannot_run_within_itself(): void
    {
        $this->expectException(EventLoopException::class);
        $this->expectExceptionMessage('already running');

        $this->subject->run(fn() => $this->subject->run(static fn() => null));
    }

    public function test_a_task_cannot_be_started_when_it_is_not_running(): void
    {
        $this->expectException(EventLoopException::class);

        $this->subject->spawn(static fn() => null);
    }

    public function test_only_a_task_can_wait(): void
    {
        $this->expectException(EventLoopException::class);
        $this->expectExceptionMessage('Only a task');

        $this->subject->sleep(0.001);
    }

    public function test_a_fiber_that_a_task_made_for_itself_cannot_wait(): void
    {
        $this->expectException(EventLoopException::class);
        $this->expectExceptionMessage('Only a task');

        $this->subject->run(function (): void {
            (new Fiber(fn() => $this->subject->sleep(0.001)))->start();
        });
    }

    public function test_what_belongs_to_the_fiber_of_a_task_is_freed_when_it_ends(): void
    {
        /** @var WeakMap<object, stdClass> $perTask */
        $perTask = new WeakMap();
        $counts = [];

        $this->subject->run(function () use ($perTask, &$counts): void {
            $channel = new Channel($this->subject);
            $this->subject->spawn(function () use ($perTask, $channel): void {
                $fiber = Fiber::getCurrent();
                self::assertNotNull($fiber);
                $perTask[$fiber] = new stdClass();
                $channel->pop(60);
            });
            $this->subject->sleep(0);
            $counts[] = $perTask->count();
            $channel->push('value');
            $this->subject->sleep(0);
            $counts[] = $perTask->count();
        });

        self::assertSame(
            [1, 0],
            $counts,
        );
    }

    public function test_waiting_again_and_again_with_a_long_timeout_does_not_pile_up_timers(): void
    {
        $grown = 0;

        $this->subject->run(function () use (&$grown): void {
            $channel = new Channel($this->subject);
            $this->subject->spawn(function () use ($channel, &$grown): void {
                $before = memory_get_usage();
                for ($i = 0; $i < 5_000; $i++) {
                    $channel->pop(60);
                    $this->subject->sleep(0);
                }
                $grown = memory_get_usage() - $before;
            });
            for ($i = 0; $i < 5_000; $i++) {
                $channel->push($i);
                $this->subject->sleep(0);
            }
        });

        self::assertLessThan(
            100_000,
            $grown,
        );
    }

    /**
     * Gives up after a second.
     */
    private function useUpTurn(): void
    {
        $started = hrtime(true);
        while (!$this->subject->isTurnOver() && hrtime(true) - $started < 1_000_000_000) {
            continue;
        }
    }

    private function assertDeadlockWithinASecond(
        int $started,
        Closure $main,
    ): void {
        $isDeadlock = false;
        try {
            $this->subject->run($main);
        } catch (DeadlockException) {
            $isDeadlock = true;
        }

        self::assertTrue($isDeadlock);
        self::assertLessThan(
            1_000_000_000,
            hrtime(true) - $started,
        );
    }
}
