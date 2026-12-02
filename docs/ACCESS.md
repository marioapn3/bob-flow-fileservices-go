# File delivery and backend integration

Client file endpoints use the user JWT. File status and variant metadata are available to the owner. An avatar that reached `READY` is also readable by an authenticated viewer when that avatar was uploaded with `PUBLIC_AVATARS=true`.

| Operation | Request |
| --- | --- |
| `POST /v1/files/batch` | `{"ids":[...]}`, up to 100 IDs. Returns authorized entries in input order, once per file. |
| `POST /v1/files/{id}/access` | `{"variant":"thumb"}`. Returns a derivative URL for a ready file. |
| `DELETE /v1/files/{id}` | Requires `Idempotency-Key`. Returns `202` once deletion is durable and blocks new grants and bindings. |

Chat images produce `thumb` and `display`. Videos produce `poster` and `poster_large`. Avatar variants use a center square crop and preserve the original scale on small images. Delivery grants cover WebP derivatives.

## Trusted backend

Configure the API with a separate `SERVICE_JWT_KEY_FILE`, `SERVICE_JWT_ISSUER`, and `SERVICE_JWT_SUBJECT`. The backend token audience is `blob-flow-internal`. The API accepts the configured service subject. Use short-lived tokens on a private internal route.

- `POST /internal/v1/files/{id}/bindings` accepts `ownerId`, `resourceType`, and `resourceId`. Supported resource types are `chat_message` for chat attachments and `profile` for avatars. Repeating a bind returns the same binding ID.
- `POST /internal/v1/files/{id}/access` accepts `bindingId`, `viewerId`, and `variant`. Before requesting this grant, the backend verifies the viewer's current membership and authority over the resource. The file service checks that this service owns the active binding.
- `DELETE /internal/v1/files/{id}/bindings/{bindingId}` releases the binding and returns `204` on replay.

Keep a durable pending binding operation in the backend transaction that creates the business record. Retry the same file and resource IDs and expose the attachment after receiving the binding ID. Persist file and binding IDs. Use the backend's own authorization for shared and legacy reads. The repository includes a reference client and mixed-reference test. [NestJS adapter](../integrations/nestjs/blob-flow.ts)

Consume the business queue with manual acknowledgment after committing business changes. Deduplicate by `eventId` in the same transaction. Compare source and profile generation and keep deletion terminal when handling out-of-order messages. Supported routing keys are `media.file.ready.v1`, `media.file.failed.v1`, and `media.file.deleted.v1`.

## CloudFront

Use the versioned delivery bucket and configure `CLOUDFRONT_ORIGIN`, `CLOUDFRONT_KEY_ID`, and `CLOUDFRONT_KEY_FILE`. The CloudFormation template creates a private delivery bucket and an OAC-signed origin. The default behavior requires a trusted key group. The `public/*` behavior serves public derivatives. [Delivery template](../deployments/aws/delivery.yaml)

Private URLs have a 60-second lifetime. Revoking a binding stops new grants. For urgent takedowns, invalidate the affected CloudFront prefix and verify the distribution reflects the change. Local Compose uses S3-signed delivery URLs.

