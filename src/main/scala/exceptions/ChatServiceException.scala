package exceptions

/**
 * Exception hierarchy for the Akka Chat Microservice.
 *
 * ┌─ ChatServiceException          (sealed abstract root)
 * │
 * ├─── ClientException             (client / registration issues)
 * │     ├── ClientAlreadyRegisteredException
 * │     ├── ClientNotFoundException
 * │     └── ClientNotInRoomException
 * │
 * ├─── RoomException               (chat-room issues)
 * │     ├── RoomNotFoundException
 * │     └── ClientAlreadyInRoomException
 * │
 * └─── NotificationException       (notification-delivery issues)
 *       ├── NotificationTargetNotFoundException
 *       └── NotificationDeliveryException
 *
 * Every leaf carries a human-readable `message`, an optional `cause`,
 * and typed fields so callers can pattern-match on the exact fault.
 */

// ── Root ─────────────────────────────────────────────────────────────────────

sealed abstract class ChatServiceException(
    message: String,
    cause: Throwable = null
) extends RuntimeException(message, cause)

// ── Client exceptions ─────────────────────────────────────────────────────────

sealed abstract class ClientException(message: String, cause: Throwable = null)
    extends ChatServiceException(message, cause)

/**
 * Thrown when a client tries to register with a name that is already in use.
 *
 * @param clientName the duplicate name
 */
final case class ClientAlreadyRegisteredException(clientName: String)
    extends ClientException(
      s"A client with the name '$clientName' is already registered."
    )

/**
 * Thrown when an operation targets a client name that is not online.
 *
 * @param clientName the missing name
 */
final case class ClientNotFoundException(clientName: String)
    extends ClientException(
      s"Client '$clientName' was not found in the registry."
    )

/**
 * Thrown when a client tries to send a message to a room it has not joined.
 *
 * @param clientName the offending client
 * @param roomName   the target room
 */
final case class ClientNotInRoomException(clientName: String, roomName: String)
    extends ClientException(
      s"Client '$clientName' is not a member of room '$roomName'. Join the room first."
    )

// ── Room exceptions ───────────────────────────────────────────────────────────

sealed abstract class RoomException(message: String, cause: Throwable = null)
    extends ChatServiceException(message, cause)

/**
 * Thrown when an operation references a room that does not exist.
 *
 * @param roomName the missing room
 */
final case class RoomNotFoundException(roomName: String)
    extends RoomException(
      s"Chat room '$roomName' does not exist."
    )

/**
 * Thrown when a client attempts to join a room they are already a member of.
 *
 * @param clientName the client
 * @param roomName   the room
 */
final case class ClientAlreadyInRoomException(clientName: String, roomName: String)
    extends RoomException(
      s"Client '$clientName' is already a member of room '$roomName'."
    )

// ── Notification exceptions ───────────────────────────────────────────────────

sealed abstract class NotificationException(message: String, cause: Throwable = null)
    extends ChatServiceException(message, cause)

/**
 * Thrown when a unicast notification targets a client that is not connected.
 *
 * @param targetClient the intended recipient
 * @param subject      the notification subject
 */
final case class NotificationTargetNotFoundException(targetClient: String, subject: String)
    extends NotificationException(
      s"Cannot deliver notification '$subject': client '$targetClient' is not connected."
    )

/**
 * Thrown when a broadcast notification is attempted with no clients connected.
 *
 * @param subject the notification subject
 */
final case class NotificationDeliveryException(subject: String)
    extends NotificationException(
      s"Broadcast notification '$subject' failed: no clients are currently connected."
    )

