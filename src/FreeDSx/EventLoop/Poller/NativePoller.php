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
use Io\Poll\Context;
use Io\Poll\Event;
use Io\Poll\FailedPollWaitException;
use Io\Poll\PollException;
use Io\Poll\Watcher;
use StreamPollHandle;
use Time\Duration;
use TypeError;

use function get_resource_id;
use function getmypid;

/**
 * Waits with the polling API of PHP 8.6.
 *
 * @internal
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
class NativePoller implements PollerInterface
{
    private Context $context;

    private int $processId;

    /**
     * @var array<int, Watcher>
     */
    private array $watchers = [];

    /**
     * @var array<int, int> The interests waited for by stream id.
     */
    private array $wanted = [];

    /**
     * @var array<int, int> The interests the operating system reports by stream id.
     */
    private array $registered = [];

    public function __construct()
    {
        $this->context = new Context();
        $this->processId = self::currentProcessId();
    }

    public function watch(
        $stream,
        Interest $interest,
    ): void {
        $id = get_resource_id($stream);
        $registered = $this->registered[$id] ?? 0;
        if (($registered & $interest->value) === 0) {
            $this->add(
                $stream,
                $id,
                $registered | $interest->value,
            );
        }
        $this->wanted[$id] = ($this->wanted[$id] ?? 0) | $interest->value;
    }

    public function unwatch(
        int $streamId,
        Interest $interest,
    ): void {
        if (isset($this->wanted[$streamId])) {
            $this->wanted[$streamId] &= ~$interest->value;
        }
    }

    public function forget(int $streamId): void
    {
        if (self::currentProcessId() !== $this->processId) {
            $this->startOver();
        }
        if (isset($this->watchers[$streamId]) && $this->watchers[$streamId]->isActive()) {
            $this->watchers[$streamId]->remove();
        }
        unset(
            $this->watchers[$streamId],
            $this->wanted[$streamId],
            $this->registered[$streamId],
        );
    }

    public function poll(int $nanoseconds): array
    {
        $ready = [];
        foreach ($this->wait($nanoseconds) as $watcher) {
            /** @var int $id */
            $id = $watcher->getData();
            $wanted = $this->wanted[$id] ?? 0;
            $fired = self::toInterests($watcher);
            if (($wanted & $fired & Interest::Read->value) !== 0) {
                $ready[] = [$id, Interest::Read];
            }
            if (($wanted & $fired & Interest::Write->value) !== 0) {
                $ready[] = [$id, Interest::Write];
            }
            $this->wanted[$id] = $wanted & ~$fired;

            // Reads stay registered to save system calls.
            $repeating = $fired & ~($wanted & Interest::Read->value);
            if ($repeating !== 0) {
                $this->silence(
                    $id,
                    $repeating,
                );
            }
        }

        return $ready;
    }

    /**
     * A forked child would take the streams that it closes away from its parent.
     */
    private function startOver(): void
    {
        $this->watchers = [];
        $this->wanted = [];
        $this->registered = [];
        $this->context = new Context();
        $this->processId = self::currentProcessId();
    }

    private static function currentProcessId(): int
    {
        return getmypid() ?: throw new EventLoopException('The ID of the process is not available.');
    }

    /**
     * @return array<Watcher>
     */
    private function wait(int $nanoseconds): array
    {
        try {
            return $this->context->wait(Duration::fromNanoseconds($nanoseconds));
        } catch (FailedPollWaitException $e) {
            if ($e->getCode() === FailedPollWaitException::ERROR_INTERRUPTED) {
                return [];
            }

            throw new EventLoopException(
                'Unable to wait on the streams.',
                previous: $e,
            );
        }
    }

    private function silence(
        int $id,
        int $interests,
    ): void {
        $keep = $this->wanted[$id] | ($this->registered[$id] & ~$interests);
        if ($keep === 0) {
            $this->forget($id);

            return;
        }

        $this->register(
            $id,
            $keep,
        );
    }

    /**
     * @param resource $stream
     */
    private function add(
        $stream,
        int $id,
        int $interests,
    ): void {
        try {
            if (isset($this->watchers[$id])) {
                $this->register(
                    $id,
                    $interests,
                );

                return;
            }
            $this->watchers[$id] = @$this->context->add(
                new StreamPollHandle($stream),
                self::toEvents($interests),
                $id,
            );
            $this->registered[$id] = $interests;
        } catch (PollException|TypeError $e) {
            throw new EventLoopException(
                'The stream cannot be waited on.',
                previous: $e,
            );
        }
    }

    private function register(
        int $id,
        int $interests,
    ): void {
        if ($this->registered[$id] === $interests) {
            return;
        }
        $this->watchers[$id]->modifyEvents(self::toEvents($interests));
        $this->registered[$id] = $interests;
    }

    private static function toInterests(Watcher $watcher): int
    {
        if ($watcher->hasTriggered(Event::Error) || $watcher->hasTriggered(Event::HangUp)) {
            return Interest::Read->value | Interest::Write->value;
        }

        return ($watcher->hasTriggered(Event::Read) ? Interest::Read->value : 0)
            | ($watcher->hasTriggered(Event::Write) ? Interest::Write->value : 0);
    }

    /**
     * @return list<Event>
     */
    private static function toEvents(int $interests): array
    {
        $events = [];
        if (($interests & Interest::Read->value) !== 0) {
            $events[] = Event::Read;
        }
        if (($interests & Interest::Write->value) !== 0) {
            $events[] = Event::Write;
        }

        return $events;
    }
}
