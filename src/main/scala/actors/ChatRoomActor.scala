package actors

import akka.actor.{Actor, ActorLogging, ActorRef, Props}
import exceptions._
import messages.Messages._

/**
 * ChatRoomActor — manages a single named chat room.
 *
 * Defensive try-catch wraps every message so that any unexpected exception
 * is caught, logged, and replied to without crashing the actor.
 */
class ChatRoomActor(roomName: String) extends Actor with ActorLogging {

  private var members: Map[String, ActorRef] = Map.empty

  override def receive: Receive = {
    case msg => try { handleMessage(msg) } catch {
      case ex: ChatServiceException =>
        log.error(ex, s"[$roomName] Caught ChatServiceException: ${ex.getMessage}")
        sender() ! ExceptionMsg(ex)
      case ex: Exception =>
        log.error(ex, s"[$roomName] Caught unexpected exception: ${ex.getMessage}")
        sender() ! ErrorMsg(s"Room '$roomName' internal error: ${ex.getMessage}")
    }
  }

  private def handleMessage(msg: Any): Unit = msg match {

    case JoinRoom(_, clientName) =>
      if (members.contains(clientName)) {
        val ex = ClientAlreadyInRoomException(clientName, roomName)
        log.warning(s"[$roomName] ${ex.getMessage}")
        sender() ! ExceptionMsg(ex)
      } else {
        members = members + (clientName -> sender())
        log.info(s"[$roomName] '$clientName' joined.  Members: ${members.keys.mkString(", ")}")
        sender() ! Ack(s"Joined room '$roomName' successfully.")
        broadcastSystem(s"*** $clientName has joined the room ***")
      }

    case LeaveRoom(_, clientName) =>
      if (members.contains(clientName)) {
        members = members - clientName
        log.info(s"[$roomName] '$clientName' left.  Members: ${members.keys.mkString(", ")}")
        broadcastSystem(s"*** $clientName has left the room ***")
      }

    case SendChatMessage(_, from, text) =>
      if (members.contains(from)) {
        log.info(s"[$roomName] $from: $text")
        members.values.foreach(_ ! ChatMessageReceived(roomName, from, text))
      } else {
        val ex = ClientNotInRoomException(from, roomName)
        log.warning(s"[$roomName] ${ex.getMessage}")
        sender() ! ExceptionMsg(ex)
      }

    case unknown =>
      log.warning(s"[$roomName] Unhandled message: $unknown")
  }

  private def broadcastSystem(text: String): Unit =
    members.values.foreach(_ ! ChatMessageReceived(roomName, "System", text))
}

object ChatRoomActor {
  def props(roomName: String): Props = Props(new ChatRoomActor(roomName))
}
