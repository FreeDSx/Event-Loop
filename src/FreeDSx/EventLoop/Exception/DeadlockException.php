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

namespace FreeDSx\EventLoop\Exception;

/**
 * Every task that is left waits for another one.
 *
 * @api
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
class DeadlockException extends EventLoopException {}
