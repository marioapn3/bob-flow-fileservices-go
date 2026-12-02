# 0002 Isolate upload proof and media job policy

Upload completion and callback reconciliation both depend on the same object proof. Multipart recovery also needs a way to model a lost S3 response in tests. The upload domain now owns limits, checksum types, manifest validation, and evidence matching. The application layer owns S3 operations and recovery from a lost completion response.

RabbitMQ delivery and PostgreSQL lease recovery share media job decisions. The media domain owns the terminal states and retry schedule. Its application layer coordinates a claim, bounded processing, and persistence before the delivery adapter acknowledges the message.

The Go package entry points and public behavior stay compatible through type aliases and integration tests. SQL stays in the existing repositories with explicit transactions. The import check keeps the extracted domain packages on the standard library and each application package on its own domain.

