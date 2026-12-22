package ru.quipy.common.utils

import java.time.Duration
import java.util.ArrayDeque
import java.util.concurrent.locks.Condition
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
    private val nanoTime: () -> Long = System::nanoTime,
) : RateLimiter {
    private val windowNanos = window.toNanos()
    private val submissions = ArrayDeque<Long>()
    private val waiters = ArrayDeque<Condition>()
    private val lock = ReentrantLock(true)

    init {
        require(rate > 0)
        require(windowNanos > 0)
    }

    override fun tick(): Boolean = lock.withLock {
        val now = nanoTime()
        removeExpired(now)
        if (waiters.isNotEmpty() || submissions.size >= rate) return@withLock false
        submissions.addLast(now)
        true
    }

    fun millisUntilAvailable(pendingRequests: Int): Long {
        require(pendingRequests > 0)
        if (lock.hasQueuedThreads() || !lock.tryLock()) {
            // Если лимитер занят, считаем текущее окно заполненным.
            val windows = (pendingRequests - 1L) / rate + 1
            return (windows * windowNanos + 999_999) / 1_000_000
        }
        try {
            val now = nanoTime()
            removeExpired(now)
            val free = rate - submissions.size
            val missing = pendingRequests - free
            if (missing <= 0) return 0L

            val windowNumber = (missing - 1) / rate + 1
            val index = ((missing - 1) % rate).toInt()
            val submittedAt = submissions.elementAtOrNull(index) ?: now
            val waitNanos = (submittedAt - now + windowNumber * windowNanos).coerceAtLeast(0)
            return (waitNanos + 999_999) / 1_000_000
        } finally {
            lock.unlock()
        }
    }

    fun awaitPermit(timeout: Duration): Boolean {
        val timeoutNanos = timeout.toNanos()
        require(timeoutNanos >= 0)
        if (timeoutNanos == 0L) return tick()
        val started = nanoTime()
        lock.lockInterruptibly()
        val ticket = lock.newCondition()
        waiters.addLast(ticket)
        try {
            while (true) {
                val now = nanoTime()
                removeExpired(now)
                val remaining = timeoutNanos - (now - started)
                if (remaining <= 0) return false
                if (waiters.first === ticket && submissions.size < rate) {
                    waiters.removeFirst()
                    submissions.addLast(now)
                    waiters.peekFirst()?.signal()
                    return true
                }
                val untilNextPermit = if (waiters.first === ticket && submissions.size >= rate) {
                    windowNanos - (now - submissions.first)
                } else remaining
                ticket.awaitNanos(minOf(remaining, untilNextPermit).coerceAtLeast(1))
            }
        } finally {
            val wasFirst = waiters.peekFirst() === ticket
            waiters.remove(ticket)
            if (wasFirst) waiters.peekFirst()?.signal()
            lock.unlock()
        }
    }

    fun waitingCount(): Int = lock.withLock { waiters.size }

    fun tickBlocking() {
        awaitPermit(Duration.ofNanos(Long.MAX_VALUE))
    }

    private fun removeExpired(now: Long) {
        while (submissions.isNotEmpty() && now - submissions.first >= windowNanos) {
            submissions.removeFirst()
            waiters.peekFirst()?.signal()
        }
    }
}
