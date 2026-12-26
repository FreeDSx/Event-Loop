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

namespace FreeDSx\EventLoop\Poller;

use FreeDSx\EventLoop\Exception\EventLoopException;
use FreeDSx\EventLoop\Exception\TooManyStreamsException;
use TypeError;
use ValueError;

use function array_filter;
use function array_keys;
use function ceil;
use function count;
use function get_resource_id;
use function intdiv;
use function is_resource;
use function restore_error_handler;
use function set_error_handler;
use function sprintf;
use function str_contains;
use function str_starts_with;
use function stream_select;
use function usleep;

use const PHP_OS_FAMILY;

/**
 * Waits with stream_select.
 *
 * @internal
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
class SelectPoller implements PollerInterface
{
    private const NANOSECONDS = 1_000_000_000;

    /**
     * The error text is the only sign that a signal ended the wait.
     */
    private const INTERRUPTED = 'Unable to select [4]';

    /**
     * @var array<int, resource>
     */
    private array $readers = [];

    /**
     * @var array<int, resource>
     */
    private array $writers = [];

    /**
     * @var array<int, true> The ids of streams known to be within the limit.
     */
    private array $checked = [];

    /**
     * @param positive-int $limit The most streams for each interest.
     */
    public function __construct(private readonly int $limit) {}

    public function watch(
        $stream,
        Interest $interest,
    ): void {
        $id = get_resource_id($stream);
        $watched = $interest === Interest::Read
            ? count($this->readers)
            : count($this->writers);
        if ($watched >= $this->limit) {
            throw new TooManyStreamsException(sprintf(
                'No more than %d streams can be waited on at once.',
                $this->limit,
            ));
        }
        $this->throwIfPastLimit(
            $stream,
            $id,
        );

        if ($interest === Interest::Read) {
            $this->readers[$id] = $stream;
        } else {
            $this->writers[$id] = $stream;
        }
    }

    public function unwatch(
        int $streamId,
        Interest $interest,
    ): void {
        if ($interest === Interest::Read) {
            unset($this->readers[$streamId]);
        } else {
            unset($this->writers[$streamId]);
        }
    }

    public function forget(int $streamId): void
    {
        unset(
            $this->readers[$streamId],
            $this->writers[$streamId],
            $this->checked[$streamId],
        );
    }

    public function poll(int $nanoseconds): array
    {
        if ($this->readers === [] && $this->writers === []) {
            usleep((int) ceil($nanoseconds / 1000));

            return [];
        }

        $read = $this->readers;
        $write = $this->writers;
        $this->select(
            $read,
            $write,
            $nanoseconds,
        );

        $ready = [];
        foreach (array_keys($read) as $id) {
            unset($this->readers[$id]);
            $ready[] = [$id, Interest::Read];
        }
        foreach (array_keys($write) as $id) {
            unset($this->writers[$id]);
            $ready[] = [$id, Interest::Write];
        }

        return $ready;
    }

    /**
     * @param array<int, resource> $read
     * @param array<int, resource> $write
     */
    private function select(
        array &$read,
        array &$write,
        int $nanoseconds,
    ): void {
        try {
            if (self::trySelect($read, $write, $nanoseconds)) {
                return;
            }
        } catch (TypeError|ValueError) {
            $read = self::closedOf($this->readers);
            $write = self::closedOf($this->writers);
            if ($read !== [] || $write !== []) {
                return;
            }
        }

        throw new EventLoopException('Unable to wait on the streams.');
    }

    /**
     * @param array<int, resource> $read
     * @param array<int, resource> $write
     */
    private static function trySelect(
        array &$read,
        array &$write,
        int $nanoseconds,
    ): bool {
        // Windows reports a refused connection here instead of as writable.
        $except = PHP_OS_FAMILY === 'Windows'
            ? $write
            : null;
        $isDone = self::selectUninterrupted(
            $read,
            $write,
            $except,
            $nanoseconds,
        );
        $write += $except ?? [];

        return $isDone;
    }

    /**
     * @param array<int, resource> $read
     * @param array<int, resource> $write
     * @param array<int, resource>|null $except
     */
    private static function selectUninterrupted(
        array &$read,
        array &$write,
        ?array &$except,
        int $nanoseconds,
    ): bool {
        do {
            $isInterrupted = false;
            $isDone = self::selectOnce(
                $read,
                $write,
                $except,
                $nanoseconds,
                $isInterrupted,
            );
            $nanoseconds = 0;
        } while (!$isDone && $isInterrupted);

        return $isDone;
    }

    /**
     * @param array<int, resource> $read
     * @param array<int, resource> $write
     * @param array<int, resource>|null $except
     */
    private static function selectOnce(
        array &$read,
        array &$write,
        ?array &$except,
        int $nanoseconds,
        bool &$isInterrupted,
    ): bool {
        // An error handler of the application could throw or hide the error.
        set_error_handler(static function (
            int $level,
            string $message,
        ) use (&$isInterrupted): bool {
            $isInterrupted = $isInterrupted || str_contains(
                $message,
                self::INTERRUPTED,
            );

            // Errors of a signal handler are left to PHP.
            return str_starts_with(
                $message,
                'stream_select(',
            );
        });

        try {
            $count = stream_select(
                $read,
                $write,
                $except,
                intdiv(
                    $nanoseconds,
                    self::NANOSECONDS,
                ),
                (int) ceil($nanoseconds % self::NANOSECONDS / 1000),
            );
        } finally {
            restore_error_handler();
        }

        return $count !== false;
    }

    /**
     * @param array<int, resource> $streams
     * @return array<int, resource>
     */
    private static function closedOf(array $streams): array
    {
        return array_filter(
            $streams,
            static fn($stream): bool => !is_resource($stream),
        );
    }

    /**
     * @param resource $stream
     */
    private function throwIfPastLimit(
        $stream,
        int $id,
    ): void {
        if (isset($this->checked[$id])) {
            return;
        }

        $read = [];
        $write = [$stream];
        $except = null;
        try {
            $isWithinLimit = self::selectUninterrupted(
                $read,
                $write,
                $except,
                0,
            );
        } catch (TypeError|ValueError $e) {
            throw new EventLoopException(
                'The stream cannot be waited on.',
                previous: $e,
            );
        }
        if (!$isWithinLimit) {
            throw new TooManyStreamsException(sprintf(
                'The stream is past the limit of %d open files that can be waited on.',
                $this->limit,
            ));
        }
        $this->checked[$id] = true;
    }
}
