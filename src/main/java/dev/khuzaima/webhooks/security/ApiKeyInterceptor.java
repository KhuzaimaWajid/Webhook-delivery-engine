package dev.khuzaima.webhooks.security;

import dev.khuzaima.webhooks.common.ApiException;
import dev.khuzaima.webhooks.tenant.Tenant;
import dev.khuzaima.webhooks.tenant.TenantRepository;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Authenticates tenant requests before the body is read or validated, so an
 * unauthenticated caller only ever sees 401. The tenant is stored as a request
 * attribute for controllers to read.
 */
@Component
public class ApiKeyInterceptor implements HandlerInterceptor {

    public static final String TENANT_ATTRIBUTE = "dev.khuzaima.webhooks.tenant";

    private final TenantRepository tenants;

    public ApiKeyInterceptor(TenantRepository tenants) {
        this.tenants = tenants;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String apiKey = BearerTokens.extract(request.getHeader("Authorization"));
        if (apiKey == null) {
            throw ApiException.unauthorized("Missing API key. Send 'Authorization: Bearer <api key>'.");
        }
        Tenant tenant = tenants.findByApiKeyHash(ApiKeys.hash(apiKey))
                .orElseThrow(() -> ApiException.unauthorized("Invalid API key."));
        request.setAttribute(TENANT_ATTRIBUTE, tenant);
        return true;
    }
}
