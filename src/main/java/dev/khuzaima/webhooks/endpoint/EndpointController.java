package dev.khuzaima.webhooks.endpoint;

import dev.khuzaima.webhooks.endpoint.EndpointService.CreatedEndpoint;
import dev.khuzaima.webhooks.endpoint.EndpointService.RotatedSecret;
import dev.khuzaima.webhooks.security.ApiKeyInterceptor;
import dev.khuzaima.webhooks.tenant.Tenant;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Tenant-facing endpoint management. Authenticated by {@link ApiKeyInterceptor}. */
@RestController
@RequestMapping("/endpoints")
public class EndpointController {

    private final EndpointService endpointService;

    public EndpointController(EndpointService endpointService) {
        this.endpointService = endpointService;
    }

    public record CreateEndpointRequest(
            @NotBlank @Size(max = 2048) String url,
            @Size(max = 100) List<@NotBlank @Size(max = 100) @Pattern(regexp = EventTypes.PATTERN,
                    message = EventTypes.PATTERN_MESSAGE) String> eventTypes) {
    }

    @PostMapping
    public ResponseEntity<CreatedEndpoint> create(
            @RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
            @Valid @RequestBody CreateEndpointRequest request) {
        CreatedEndpoint created = endpointService.create(tenant, request.url(), request.eventTypes());
        return ResponseEntity.status(HttpStatus.CREATED).body(created);
    }

    @GetMapping
    public List<Endpoint> list(@RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant) {
        return endpointService.list(tenant);
    }

    @GetMapping("/{id}")
    public Endpoint get(
            @RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
            @PathVariable("id") UUID id) {
        return endpointService.get(tenant, id);
    }

    @PostMapping("/{id}/rotate-secret")
    public RotatedSecret rotateSecret(
            @RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
            @PathVariable("id") UUID id) {
        return endpointService.rotateSecret(tenant, id);
    }

    @PostMapping("/{id}/disable")
    public Endpoint disable(
            @RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
            @PathVariable("id") UUID id) {
        return endpointService.setEnabled(tenant, id, false);
    }

    @PostMapping("/{id}/enable")
    public Endpoint enable(
            @RequestAttribute(ApiKeyInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
            @PathVariable("id") UUID id) {
        return endpointService.setEnabled(tenant, id, true);
    }
}
