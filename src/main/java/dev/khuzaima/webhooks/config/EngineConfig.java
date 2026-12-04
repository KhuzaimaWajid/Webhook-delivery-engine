package dev.khuzaima.webhooks.config;

import dev.khuzaima.webhooks.delivery.Backoff;
import dev.khuzaima.webhooks.delivery.WebhookSender;
import dev.khuzaima.webhooks.security.UrlPolicy;
import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class EngineConfig {

    private static final Logger log = LoggerFactory.getLogger(EngineConfig.class);

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public UrlPolicy urlPolicy(AppProperties properties) {
        boolean allowPrivate = properties.security().allowPrivateNetworks();
        if (allowPrivate) {
            log.warn("app.security.allow-private-networks=true: endpoints may point at private and loopback"
                    + " addresses. Use this only for local development and tests.");
        }
        return new UrlPolicy(allowPrivate);
    }

    @Bean
    public Backoff backoff(AppProperties properties) {
        AppProperties.Delivery delivery = properties.delivery();
        return new Backoff(delivery.backoffInitial(), delivery.backoffMax(), delivery.backoffMultiplier());
    }

    @Bean
    public WebhookSender webhookSender(AppProperties properties, UrlPolicy urlPolicy, Clock clock) {
        AppProperties.Delivery delivery = properties.delivery();
        return new WebhookSender(
                WebhookSender.newHttpClient(delivery.connectTimeout()),
                urlPolicy,
                delivery.connectTimeout(),
                delivery.requestTimeout(),
                delivery.maxResponseBytes(),
                clock);
    }
}
