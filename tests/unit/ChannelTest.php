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

use FreeDSx\EventLoop\Channel;
use FreeDSx\EventLoop\EventLoop;
use FreeDSx\EventLoop\Exception\ChannelClosedException;
use FreeDSx\EventLoop\Exception\TimeoutException;
use PHPUnit\Framework\TestCase;

use function usleep;

final class ChannelTest extends TestCase
{
    private EventLoop $loop;

    /**
     * @var Channel<mixed>
     */
    private Channel $subject;

    protected function setUp(): void
    {
        $this->loop = EventLoop::create();
        $this->subject = new Channel($this->loop);
    }

    public function test_values_come_out_in_the_order_they_went_in(): void
    {
        $values = [];

        $this->loop->run(function () use (&$values): void {
            $this->loop->spawn(function (): void {
                foreach ([1, 2, 3, 4, 5] as $value) {
                    $this->subject->push($value);
                }
            });
            foreach ([1, 2, 3, 4, 5] as $ignored) {
                $values[] = $this->subject->pop();
            }
        });

        self::assertSame(
            [1, 2, 3, 4, 5],
            $values,
        );
    }

    public function test_null_is_a_value_like_any_other(): void
    {
        $value = 'none';

        $this->loop->run(function () use (&$value): void {
            $this->loop->spawn(fn() => $this->subject->push(null));
            $value = $this->subject->pop();
        });

        self::assertNull($value);
    }

    public function test_tasks_that_wait_for_a_value_are_served_in_turn(): void
    {
        $received = [];

        $this->loop->run(function () use (&$received): void {
            foreach (['a', 'b'] as $name) {
                $this->loop->spawn(function () use (&$received, $name): void {
                    $received[$name] = $this->subject->pop();
                });
            }
            $this->loop->sleep(0);
            $this->subject->push('first');
            $this->subject->push('second');
        });

        self::assertSame(
            ['a' => 'first', 'b' => 'second'],
            $received,
        );
    }

    public function test_a_later_pop_does_not_take_the_value_of_a_task_that_waited(): void
    {
        $received = [];

        $this->loop->run(function () use (&$received): void {
            $this->loop->spawn(function () use (&$received): void {
                $received[] = $this->subject->pop();
            });
            $this->loop->sleep(0);
            $this->subject->push('first');
            $this->loop->spawn(fn() => $this->subject->push('second'));
            $received[] = $this->subject->pop();
        });

        self::assertSame(
            ['first', 'second'],
            $received,
        );
    }

    public function test_a_pop_fails_when_no_value_arrives_in_time(): void
    {
        $this->expectException(TimeoutException::class);

        $this->loop->run(fn() => $this->subject->pop(0.005));
    }

    public function test_a_value_is_not_given_to_a_task_that_gave_up(): void
    {
        $value = null;

        $this->loop->run(function () use (&$value): void {
            $hasGivenUp = new Channel($this->loop);
            $this->loop->spawn(function () use ($hasGivenUp): void {
                try {
                    $this->subject->pop(0.001);
                } catch (TimeoutException) {
                    $hasGivenUp->push(true);
                }
            });
            $hasGivenUp->pop();
            $this->subject->push('kept');
            $value = $this->subject->pop(0);
        });

        self::assertSame(
            'kept',
            $value,
        );
    }

    public function test_a_value_is_not_given_to_a_task_about_to_give_up(): void
    {
        $outcomes = [];

        $this->loop->run(function () use (&$outcomes): void {
            $this->loop->spawn(function (): void {
                $this->loop->sleep(0.001);
                $this->subject->push('kept');
            });
            $this->loop->spawn(function () use (&$outcomes): void {
                try {
                    $outcomes[] = $this->subject->pop(0.002);
                } catch (TimeoutException) {
                    $outcomes[] = 'gave up';
                }
            });
            $this->loop->sleep(0);
            self::blockUntilBothAreDue();
        });

        self::assertSame(
            ['gave up'],
            $outcomes,
        );
        self::assertSame(
            'kept',
            $this->subject->pop(),
        );
    }

    public function test_a_closed_channel_gives_the_values_it_still_has(): void
    {
        $value = null;

        $this->loop->run(function () use (&$value): void {
            $this->subject->push('last');
            $this->subject->close();
            $value = $this->subject->pop();
        });

        self::assertSame(
            'last',
            $value,
        );
    }

    public function test_a_pop_from_a_closed_and_empty_channel_fails(): void
    {
        $this->subject->close();

        $this->expectException(ChannelClosedException::class);

        $this->subject->pop();
    }

    public function test_a_push_to_a_closed_channel_fails(): void
    {
        $this->subject->close();

        $this->expectException(ChannelClosedException::class);

        $this->subject->push('value');
    }

    public function test_closing_ends_a_pop_that_waits(): void
    {
        $this->expectException(ChannelClosedException::class);

        $this->loop->run(function (): void {
            $this->loop->spawn(fn() => $this->subject->close());
            $this->subject->pop();
        });
    }

    public function test_it_is_empty_until_it_holds_a_value(): void
    {
        $isEmpty = [$this->subject->isEmpty()];
        $this->subject->push('value');
        $isEmpty[] = $this->subject->isEmpty();
        $this->subject->pop();
        $isEmpty[] = $this->subject->isEmpty();

        self::assertSame(
            [true, false, true],
            $isEmpty,
        );
    }

    private static function blockUntilBothAreDue(): void
    {
        usleep(5_000);
    }
}
