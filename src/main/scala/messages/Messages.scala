package messages

import akka.actor.ActorRef
import exceptions.ChatServiceException

/**
 * Central message protocol for the Akka chat + notification microservice.
 *
 * ─────────────────────────────────────────────────────────────────────────
 *  Flow overview
 * ─────────────────────────────────────────────────────────────────────────
 *
 *   Client ──► ChatServerActor ──► ChatRoomActor ──► all member ClientActors
 *   Client ──► ChatServerActor ──► NotificationActor ──► target ClientActor(s)
 *
 * ─────────────────────────────────────────────────────────────────────────
 */
object Messages {

  // ── Client registration ───────────────────────────────────────────────

  /** Sent by a ClientActor to the ChatServerActor when it comes online. */
  case class RegisterClient(name: String, ref: ActorRef)

  /** Sent when a client disconnects / shuts down. */
  case class UnregisterClient(name: String)

  // ── Room management ───────────────────────────────────────────────────

  /** Ask the server to create a new chat room. */
  case class CreateRoom(roomName: String)

  /** Ask the server for the list of available rooms. */
  case object GetRooms

  /** Reply carrying the current room list. */
  case class RoomList(rooms: List[String])

  // ── Chat ──────────────────────────────────────────────────────────────

  /** Client → Server: join a named room. */
  case class JoinRoom(roomName: String, clientName: String)

  /** Client → Server: leave a named room. */
  case class LeaveRoom(roomName: String, clientName: String)

  /** Client → Server: send a message to a room. */
  case class SendChatMessage(roomName: String, from: String, text: String)

  /** ChatRoomActor → every member ClientActor: broadcast of a chat message. */
  case class ChatMessageReceived(roomName: String, from: String, text: String)

  /** Client → Server: send a direct (private) message. */
  case class SendPrivateMessage(from: String, to: String, text: String)

  /** Delivered to the target ClientActor for a private message. */
  case class PrivateMessageReceived(from: String, text: String)

  // ── Notifications ─────────────────────────────────────────────────────

  /** Client/Service → NotificationActor: unicast notification. */
  case class SendNotification(to: String, subject: String, body: String)

  /** Client/Service → NotificationActor: broadcast notification to everyone. */
  case class BroadcastNotification(subject: String, body: String)

  /** Delivered to a ClientActor when a notification arrives for it. */
  case class NotificationReceived(subject: String, body: String)

  // ── System ────────────────────────────────────────────────────────────

  /** Generic acknowledgement. */
  case class Ack(message: String)

  /**
   * Typed error response — wraps one of our custom ChatServiceExceptions
   * so the receiver can pattern-match on the concrete subtype.
   *
   * @param exception the specific ChatServiceException that was raised
   */
  case class ExceptionMsg(exception: ChatServiceException)

  /**
   * Plain-text error response (kept for backwards compatibility and for
   * infrastructure-level faults that are not covered by a typed exception).
   */
  case class ErrorMsg(message: String)
}

