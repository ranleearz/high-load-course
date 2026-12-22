package ru.quipy.config

import io.micrometer.core.instrument.MeterRegistry
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter
import java.util.concurrent.TimeUnit

@Component
@EnableScheduling
class RequestMetrics(private val registry: MeterRegistry) : OncePerRequestFilter() {
    private val log = LoggerFactory.getLogger(javaClass)

    override fun shouldNotFilter(request: HttpServletRequest): Boolean =
        request.method != "POST" || !request.requestURI.startsWith("/orders")

    override fun doFilterInternal(request: HttpServletRequest, response: HttpServletResponse, chain: FilterChain) {
        val operation = if (request.requestURI == "/orders") "createOrder" else "payOrder"
        val start = System.nanoTime()
        var status = 500
        try {
            chain.doFilter(request, response)
            status = response.status
        } finally {
            registry.timer("shop.request", "operation", operation, "status", status.toString())
                .record(System.nanoTime() - start, TimeUnit.NANOSECONDS)
        }
    }

    @Scheduled(fixedDelay = 10_000)
    fun logRequestTotals() {
        val totals = registry.find("shop.request").timers().joinToString("; ") { timer ->
            "${timer.id.getTag("operation")} ${timer.id.getTag("status")} count=${timer.count()} maxMs=${timer.max(TimeUnit.MILLISECONDS).toLong()}"
        }
        if (totals.isNotEmpty()) log.info("Order HTTP totals: {}", totals)
    }
}
