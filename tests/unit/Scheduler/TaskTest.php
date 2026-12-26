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

use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Scheduler\Task;
use PHPUnit\Framework\TestCase;

final class TaskTest extends TestCase
{
    public function test_a_second_wait_is_refused_and_leaves_the_first_one_in_place(): void
    {
        $subject = new Task(static fn() => null);
        $subject->startWait();
        $isRefused = false;

        try {
            $subject->startWait();
        } catch (EventLoopException) {
            $isRefused = true;
        }

        self::assertTrue($isRefused);
        self::assertTrue($subject->stopWait());
    }
}
