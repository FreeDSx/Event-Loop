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

namespace FreeDSx\EventLoop\Scheduler;

use SplMinHeap;

use function count;
use function spl_object_id;

use const PHP_INT_MAX;

/**
 * The deadlines of waiting tasks in nanoseconds.
 *
 * @internal
 *
 * @author Chad Sikorra <Chad.Sikorra@gmail.com>
 */
class TimerQueue
{
    private const SPARE_ALARMS = 64;

    /**
     * @var SplMinHeap<array{int, int, Task}>
     */
    private SplMinHeap $alarms;

    /**
     * @var array<int, int>
     */
    private array $deadlines = [];

    /**
     * @var array<int, int>
     */
    private array $nextAlarms = [];

    private int $sequence = 0;

    public function __construct()
    {
        $this->alarms = new SplMinHeap();
    }

    public function isEmpty(): bool
    {
        return $this->deadlines === [];
    }

    public function start(
        Task $task,
        int $deadline,
    ): void {
        $id = spl_object_id($task);
        $this->deadlines[$id] = $deadline;

        // An earlier alarm is moved once it goes off.
        if (($this->nextAlarms[$id] ?? PHP_INT_MAX) <= $deadline) {
            return;
        }

        $this->setAlarm(
            $task,
            $deadline,
        );
        if ($this->alarms->count() > 2 * count($this->deadlines) + self::SPARE_ALARMS) {
            $this->dropStaleAlarms();
        }
    }

    public function stop(Task $task): void
    {
        unset($this->deadlines[spl_object_id($task)]);
    }

    /**
     * The earliest time a task can expire, or null without an alarm.
     */
    public function nextAlarm(): ?int
    {
        return $this->alarms->isEmpty()
            ? null
            : $this->alarms->top()[0];
    }

    /**
     * @return list<Task>
     */
    public function takeExpired(int $now): array
    {
        $expired = [];
        while (!$this->alarms->isEmpty() && $this->alarms->top()[0] <= $now) {
            [$time, , $task] = $this->alarms->extract();
            $id = spl_object_id($task);
            if (($this->nextAlarms[$id] ?? null) === $time) {
                unset($this->nextAlarms[$id]);
            }
            $deadline = $this->deadlines[$id] ?? null;
            if ($deadline === null) {
                continue;
            }
            if ($deadline > $time) {
                $this->start(
                    $task,
                    $deadline,
                );

                continue;
            }
            $this->stop($task);
            $expired[] = $task;
        }

        return $expired;
    }

    public function clear(): void
    {
        $this->alarms = new SplMinHeap();
        $this->deadlines = [];
        $this->nextAlarms = [];
    }

    private function setAlarm(
        Task $task,
        int $time,
    ): void {
        $this->nextAlarms[spl_object_id($task)] = $time;
        $this->alarms->insert([
            $time,
            $this->sequence++,
            $task,
        ]);
    }

    private function dropStaleAlarms(): void
    {
        $alarms = $this->alarms;
        $this->alarms = new SplMinHeap();
        $this->nextAlarms = [];

        foreach ($alarms as [, , $task]) {
            $id = spl_object_id($task);
            if (isset($this->deadlines[$id]) && !isset($this->nextAlarms[$id])) {
                $this->setAlarm(
                    $task,
                    $this->deadlines[$id],
                );
            }
        }
    }
}
