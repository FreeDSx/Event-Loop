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

namespace Tests\Unit\FreeDSx\EventLoop\Poller;

use FreeDSx\EventLoop\EventLoop;
use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Poller\PollerType;
use PHPUnit\Framework\TestCase;

use const PHP_OS_FAMILY;
use const PHP_VERSION_ID;

final class PollerTypeTest extends TestCase
{
    public function test_the_best_one_depends_on_the_php_version(): void
    {
        self::assertSame(
            PHP_VERSION_ID >= 80600
                ? PollerType::Native
                : PollerType::Select,
            PollerType::best(),
        );
    }

    public function test_select_works_everywhere(): void
    {
        self::assertTrue(PollerType::Select->isAvailable());
    }

    public function test_a_loop_cannot_be_made_with_one_that_is_not_available(): void
    {
        if (PollerType::Native->isAvailable()) {
            self::markTestSkipped('PHP 8.6 has all of them.');
        }

        $this->expectException(EventLoopException::class);

        EventLoop::create(PollerType::Native);
    }

    public function test_only_select_has_a_limit(): void
    {
        self::assertSame(
            [null, PHP_OS_FAMILY === 'Windows' ? 256 : 1024],
            [
                PollerType::Native->maxStreams(),
                PollerType::Select->maxStreams(),
            ],
        );
    }

    public function test_the_loop_has_the_limit_of_what_it_was_made_with(): void
    {
        self::assertSame(
            PollerType::Select->maxStreams(),
            EventLoop::create(PollerType::Select)->maxStreams(),
        );
    }
}
