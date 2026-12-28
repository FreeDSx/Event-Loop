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

namespace Tests\Support\FreeDSx\EventLoop;

use Closure;

use function ini_restore;
use function ini_set;

trait TaskMemoryTrait
{
    /**
     * Has every task that is started meanwhile ask for more memory than a process can address.
     *
     * @param Closure(): void $during
     */
    private static function withoutMemoryForTasks(Closure $during): void
    {
        ini_set(
            'fiber.stack_size',
            '1048576G',
        );
        try {
            $during();
        } finally {
            ini_restore('fiber.stack_size');
        }
    }
}
