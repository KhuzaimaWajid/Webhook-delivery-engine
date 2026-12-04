package dev.khuzaima.webhooks.admin;

import dev.khuzaima.webhooks.admin.AdminService.CreatedTenant;
import dev.khuzaima.webhooks.admin.AdminService.DeliveryDetails;
import dev.khuzaima.webhooks.admin.AdminService.Stats;
import dev.khuzaima.webhooks.delivery.DeliveryRepository.DeadLetter;
import dev.khuzaima.webhooks.security.AdminTokenInterceptor;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Operator API. Authenticated by {@link AdminTokenInterceptor}. */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final AdminService adminService;

    public AdminController(AdminService adminService) {
        this.adminService = adminService;
    }

    public record CreateTenantRequest(@NotBlank @Size(max = 200) String name) {
    }

    public record ReplayDeadLettersRequest(UUID endpointId, @Min(1) @Max(AdminService.MAX_REPLAY_LIMIT) Integer limit) {
    }

    public record ReplayResult(int replayed) {
    }

    public record ReplayAccepted(UUID deliveryId, String status) {
    }

    /** Creates a tenant. The API key is in this response only; it is stored hashed. */
    @PostMapping("/tenants")
    public ResponseEntity<CreatedTenant> createTenant(@Valid @RequestBody CreateTenantRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(adminService.createTenant(request.name()));
    }

    /** Deliveries that used up all their attempts, newest first. */
    @GetMapping("/dead-letters")
    public List<DeadLetter> deadLetters(
            @RequestParam(name = "endpointId", required = false) UUID endpointId,
            @RequestParam(name = "limit", defaultValue = "50") int limit) {
        return adminService.deadLetters(endpointId, limit);
    }

    /** Re-queues dead letters (oldest first), e.g. after the customer fixed their endpoint. */
    @PostMapping("/dead-letters/replay")
    public ReplayResult replayDeadLetters(@Valid @RequestBody(required = false) ReplayDeadLettersRequest request) {
        UUID endpointId = request == null ? null : request.endpointId();
        Integer limit = request == null ? null : request.limit();
        return new ReplayResult(adminService.replayDeadLetters(endpointId, limit));
    }

    /** One delivery with its full attempt history. */
    @GetMapping("/deliveries/{id}")
    public DeliveryDetails delivery(@PathVariable("id") UUID id) {
        return adminService.delivery(id);
    }

    /** Re-queues one DEAD (or already DELIVERED) delivery with a fresh attempt budget. */
    @PostMapping("/deliveries/{id}/replay")
    public ResponseEntity<ReplayAccepted> replay(@PathVariable("id") UUID id) {
        adminService.replay(id);
        return ResponseEntity.accepted().body(new ReplayAccepted(id, "PENDING"));
    }

    /** Delivery counts by status and every endpoint's circuit state. */
    @GetMapping("/stats")
    public Stats stats(@RequestParam(name = "endpointId", required = false) UUID endpointId) {
        return adminService.stats(endpointId);
    }
}
