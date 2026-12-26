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

namespace Tests\Unit\FreeDSx\EventLoop\Scheduler;

use FreeDSx\EventLoop\Scheduler\Task;
use FreeDSx\EventLoop\Scheduler\TimerQueue;
use PHPUnit\Framework\TestCase;
use WeakReference;

final class TimerQueueTest extends TestCase
{
    private TimerQueue $subject;

    private Task $task;

    protected function setUp(): void
    {
        $this->subject = new TimerQueue();
        $this->task = self::task();
    }

    public function test_a_task_expires_at_its_deadline_and_not_before(): void
    {
        $this->subject->start(
            $this->task,
            100,
        );

        self::assertSame(
            [[], [$this->task], []],
            [
                $this->subject->takeExpired(99),
                $this->subject->takeExpired(100),
                $this->subject->takeExpired(200),
            ],
        );
    }

    public function test_expired_tasks_come_in_the_order_of_their_deadlines(): void
    {
        $later = self::task();
        $this->subject->start(
            $later,
            200,
        );
        $this->subject->start(
            $this->task,
            100,
        );

        self::assertSame(
            [$this->task, $later],
            $this->subject->takeExpired(300),
        );
    }

    public function test_a_deadline_that_was_moved_does_not_change_the_order(): void
    {
        $moved = self::task();
        $this->subject->start(
            $moved,
            50,
        );
        $this->subject->start(
            $moved,
            200,
        );
        $this->subject->start(
            $this->task,
            100,
        );

        self::assertSame(
            [$this->task, $moved],
            $this->subject->takeExpired(300),
        );
    }

    public function test_tasks_with_the_same_deadline_expire_in_the_order_they_started(): void
    {
        $second = self::task();
        $this->subject->start(
            $this->task,
            100,
        );
        $this->subject->start(
            $second,
            100,
        );

        self::assertSame(
            [$this->task, $second],
            $this->subject->takeExpired(100),
        );
    }

    public function test_a_stopped_task_does_not_expire(): void
    {
        $this->subject->start(
            $this->task,
            100,
        );
        $this->subject->stop($this->task);

        self::assertSame(
            [],
            $this->subject->takeExpired(100),
        );
    }

    public function test_a_later_deadline_replaces_the_one_before(): void
    {
        $this->subject->start(
            $this->task,
            100,
        );
        $this->subject->stop($this->task);
        $this->subject->start(
            $this->task,
            200,
        );

        self::assertSame(
            [[], [$this->task]],
            [
                $this->subject->takeExpired(150),
                $this->subject->takeExpired(200),
            ],
        );
    }

    public function test_an_earlier_deadline_replaces_the_one_before(): void
    {
        $this->subject->start(
            $this->task,
            200,
        );
        $this->subject->stop($this->task);
        $this->subject->start(
            $this->task,
            100,
        );

        self::assertSame(
            [[$this->task], []],
            [
                $this->subject->takeExpired(100),
                $this->subject->takeExpired(200),
            ],
        );
    }

    public function test_a_long_deadline_holds_after_a_short_one_expired(): void
    {
        $this->subject->start(
            $this->task,
            1000,
        );
        $this->subject->start(
            $this->task,
            100,
        );
        $this->subject->takeExpired(100);
        $this->subject->start(
            $this->task,
            1100,
        );

        self::assertSame(
            [[], [$this->task]],
            [
                $this->subject->takeExpired(1000),
                $this->subject->takeExpired(1100),
            ],
        );
    }

    public function test_the_next_alarm_is_the_earliest(): void
    {
        self::assertNull($this->subject->nextAlarm());

        $this->subject->start(
            self::task(),
            200,
        );
        $this->subject->start(
            $this->task,
            100,
        );

        self::assertSame(
            100,
            $this->subject->nextAlarm(),
        );
    }

    public function test_it_is_empty_when_no_task_has_a_deadline(): void
    {
        $isEmpty = [$this->subject->isEmpty()];
        $this->subject->start(
            $this->task,
            100,
        );
        $isEmpty[] = $this->subject->isEmpty();
        $this->subject->stop($this->task);
        $isEmpty[] = $this->subject->isEmpty();

        self::assertSame(
            [true, false, true],
            $isEmpty,
        );
    }

    public function test_tasks_that_no_longer_wait_are_freed_before_their_deadline(): void
    {
        $this->subject->start(
            $this->task,
            500,
        );
        $first = self::task();
        $firstReference = WeakReference::create($first);
        $this->startAndStop($first);
        unset($first);

        for ($i = 0; $i < 200; $i++) {
            $this->startAndStop(self::task());
        }

        self::assertNull($firstReference->get());
        self::assertSame(
            [[], [$this->task]],
            [
                $this->subject->takeExpired(499),
                $this->subject->takeExpired(500),
            ],
        );
    }

    private function startAndStop(Task $task): void
    {
        $this->subject->start(
            $task,
            1000,
        );
        $this->subject->stop($task);
    }

    private static function task(): Task
    {
        return new Task(static fn() => null);
    }
}
