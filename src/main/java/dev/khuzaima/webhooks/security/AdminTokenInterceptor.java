package dev.khuzaima.webhooks.security;

import dev.khuzaima.webhooks.common.ApiException;
import dev.khuzaima.webhooks.config.AppProperties;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/** Protects /admin/** with a single operator token. No token configured = admin API off. */
@Component
public class AdminTokenInterceptor implements HandlerInterceptor {

    private final AppProperties.Api settings;

    public AdminTokenInterceptor(AppProperties properties) {
        this.settings = properties.api();
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (!settings.adminEnabled()) {
            throw ApiException.unauthorized("The admin API is disabled. Set app.api.admin-token (ADMIN_TOKEN) to enable it.");
        }
        String token = BearerTokens.extract(request.getHeader("Authorization"));
        if (!BearerTokens.constantTimeEquals(settings.adminToken(), token)) {
            throw ApiException.unauthorized("Missing or invalid admin token.");
        }
        return true;
    }
}
