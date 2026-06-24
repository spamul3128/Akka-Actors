package actors

import akka.actor.{Actor, ActorLogging, ActorRef, Props}
import exceptions._
import messages.Messages._

/**
 * ClientActor  –  represents one connected end-user / client.
 *
 * On start-up it registers itself with the ChatServerActor.
 * It handles all inbound deliveries (chat messages, private messages,
 * notifications, acks, errors) and logs them for demonstration purposes.
 *
 * In a real system the `receive` handler would push the events over a
 * WebSocket / HTTP SSE / gRPC stream to the actual front-end.
 */
class ClientActor(clientName: String, server: ActorRef) extends Actor with ActorLogging {

  override def preStart(): Unit = {
    // Register with the server when this actor starts.
    server ! RegisterClient(clientName, self)
  }

  override def postStop(): Unit = {
    server ! UnregisterClient(clientName)
  }

  override def receive: Receive = {

    // ══════════════════════════════════════════════════════════════════════
    //  OUTBOUND — commands this client wants to send (forwarded to server)
    // ══════════════════════════════════════════════════════════════════════

    // ── Join / leave a room ────────────────────────────────────────────────
    case msg: JoinRoom  => server.tell(msg, self)
    case msg: LeaveRoom => server.tell(msg, self)

    // ── Send a chat message to a room ─────────────────────────────────────
    case msg: SendChatMessage => server.tell(msg, self)

    // ── Send a private (direct) message ───────────────────────────────────
    case msg: SendPrivateMessage => server.tell(msg, self)

    // ══════════════════════════════════════════════════════════════════════
    //  INBOUND — deliveries coming back from the server / room actors
    // ══════════════════════════════════════════════════════════════════════

    // ── Positive acknowledgements ──────────────────────────────────────────
    case Ack(msg) =>
      log.info(s"[$clientName] ✔ $msg")

    // ── Typed exception responses (pattern-match on every concrete subtype) ─
    case ExceptionMsg(ex) => ex match {

      // Client exceptions
      case ClientAlreadyRegisteredException(name) =>
        log.error(s"[$clientName] ✘ [ClientAlreadyRegisteredException] " +
          s"Registration refused — '$name' is already in use.")

      case ClientNotFoundException(name) =>
        log.error(s"[$clientName] ✘ [ClientNotFoundException] " +
          s"Target client '$name' is not connected.")

      case ClientNotInRoomException(client, room) =>
        log.error(s"[$clientName] ✘ [ClientNotInRoomException] " +
          s"'$client' tried to message room '$room' without joining first.")

      // Room exceptions
      case RoomNotFoundException(room) =>
        log.error(s"[$clientName] ✘ [RoomNotFoundException] " +
          s"Room '$room' does not exist.")

      case ClientAlreadyInRoomException(client, room) =>
        log.warning(s"[$clientName] ✘ [ClientAlreadyInRoomException] " +
          s"'$client' is already a member of '$room'.")

      // Notification exceptions
      case NotificationTargetNotFoundException(target, subject) =>
        log.error(s"[$clientName] ✘ [NotificationTargetNotFoundException] " +
          s"Could not deliver '$subject' — '$target' is offline.")

      case NotificationDeliveryException(subject) =>
        log.error(s"[$clientName] ✘ [NotificationDeliveryException] " +
          s"Broadcast '$subject' failed — no clients connected.")
    }

    // ── Legacy plain-text error (kept for infrastructure faults) ──────────
    case ErrorMsg(msg) =>
      log.warning(s"[$clientName] ✘ ERROR: $msg")

    // ── Incoming chat room message ─────────────────────────────────────────
    case ChatMessageReceived(roomName, from, text) =>
      log.info(s"[$clientName] 💬 [$roomName] $from: $text")

    // ── Incoming private message ───────────────────────────────────────────
    case PrivateMessageReceived(from, text) =>
      log.info(s"[$clientName] 🔒 (DM from $from): $text")

    // ── Incoming notification ──────────────────────────────────────────────
    case NotificationReceived(subject, body) =>
      log.info(s"[$clientName] 🔔 NOTIFICATION — [$subject] $body")

    // ── Room list reply ────────────────────────────────────────────────────
    case RoomList(rooms) =>
      log.info(s"[$clientName] 📋 Available rooms: ${rooms.mkString(", ")}")

    case unknown =>
      log.warning(s"[$clientName] Unhandled message: $unknown")
  }
}

object ClientActor {
  def props(clientName: String, server: ActorRef): Props =
    Props(new ClientActor(clientName, server))
}

