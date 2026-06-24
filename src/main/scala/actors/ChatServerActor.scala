package actors

import akka.actor.{Actor, ActorLogging, ActorRef, OneForOneStrategy, Props, SupervisorStrategy}
import akka.actor.SupervisorStrategy.{Escalate, Resume}
import exceptions._
import messages.Messages._

/**
 * ChatServerActor  –  central hub of the microservice.
 *
 * Supervisor strategy
 * ────────────────────
 *  • ChatServiceException → Resume  : the child keeps its state; no restart.
 *  • Any other Throwable  → Escalate: let the default Akka strategy decide.
 *
 * Defensive try-catch
 * ────────────────────
 *  Every message is processed inside a try block.  Unexpected runtime faults
 *  are caught, logged, and replied to with an ErrorMsg so the actor never
 *  crashes from an unhandled exception.
 */
class ChatServerActor extends Actor with ActorLogging {

  // ── Supervisor strategy for child actors (ChatRoomActor, NotificationActor)
  override val supervisorStrategy: SupervisorStrategy =
    OneForOneStrategy() {
      case _: ChatServiceException => Resume    // known domain fault – keep going
      case _: Exception            => Resume    // unexpected fault  – still keep going
      case _: Throwable            => Escalate  // fatal – let parent decide
    }

  // ── Registries ──────────────────────────────────────────────────────────
  private var clients:   Map[String, ActorRef] = Map.empty
  private var chatRooms: Map[String, ActorRef] = Map.empty

  private val notificationActor: ActorRef =
    context.actorOf(NotificationActor.props(), "notification-actor")

  // ── Helpers ──────────────────────────────────────────────────────────────
  private def pushRegistryToNotificationActor(): Unit =
    notificationActor ! clients

  private def getOrCreateRoom(roomName: String): ActorRef =
    chatRooms.getOrElse(roomName, {
      val room = context.actorOf(ChatRoomActor.props(roomName), s"room-$roomName")
      chatRooms = chatRooms + (roomName -> room)
      log.info(s"[Server] Created new chat room '$roomName'.")
      room
    })

  // ── Message handling (wrapped in try-catch for resilience) ───────────────
  override def receive: Receive = {
    case msg => try { handleMessage(msg) } catch {
      case ex: ChatServiceException =>
        log.error(ex, s"[Server] Caught ChatServiceException: ${ex.getMessage}")
        sender() ! ExceptionMsg(ex)
      case ex: Exception =>
        log.error(ex, s"[Server] Caught unexpected exception: ${ex.getMessage}")
        sender() ! ErrorMsg(s"Internal server error: ${ex.getMessage}")
    }
  }

  private def handleMessage(msg: Any): Unit = msg match {

    // ─ Client lifecycle ────────────────────────────────────────────────────
    case RegisterClient(name, ref) =>
      if (clients.contains(name)) {
        val ex = ClientAlreadyRegisteredException(name)
        log.warning(s"[Server] ${ex.getMessage}")
        sender() ! ExceptionMsg(ex)
      } else {
        clients = clients + (name -> ref)
        pushRegistryToNotificationActor()
        log.info(s"[Server] Client '$name' registered.  Online: ${clients.keys.mkString(", ")}")
        sender() ! Ack(s"Welcome, $name! You are now connected.")
      }

    case UnregisterClient(name) =>
      clients = clients - name
      pushRegistryToNotificationActor()
      log.info(s"[Server] Client '$name' unregistered.  Online: ${clients.keys.mkString(", ")}")

    // ─ Room management ──────────────────────────────────────────────────────
    case CreateRoom(roomName) =>
      val _ = getOrCreateRoom(roomName)
      sender() ! Ack(s"Room '$roomName' is ready.")

    case GetRooms =>
      sender() ! RoomList(chatRooms.keys.toList.sorted)

    // ─ Chat ─────────────────────────────────────────────────────────────────
    case msg @ JoinRoom(roomName, _) =>
      getOrCreateRoom(roomName).forward(msg)

    case msg @ LeaveRoom(roomName, _) =>
      chatRooms.get(roomName) match {
        case Some(room) => room.forward(msg)
        case None =>
          val ex = RoomNotFoundException(roomName)
          log.warning(s"[Server] ${ex.getMessage}")
          sender() ! ExceptionMsg(ex)
      }

    case msg @ SendChatMessage(roomName, _, _) =>
      chatRooms.get(roomName) match {
        case Some(room) => room.forward(msg)
        case None =>
          val ex = RoomNotFoundException(roomName)
          log.warning(s"[Server] ${ex.getMessage}")
          sender() ! ExceptionMsg(ex)
      }

    // ─ Private messages ──────────────────────────────────────────────────────
    case SendPrivateMessage(from, to, text) =>
      clients.get(to) match {
        case Some(ref) =>
          ref ! PrivateMessageReceived(from, text)
          log.info(s"[Server] Private: $from → $to")
        case None =>
          val ex = ClientNotFoundException(to)
          log.warning(s"[Server] ${ex.getMessage}")
          sender() ! ExceptionMsg(ex)
      }

    // ─ Notifications ─────────────────────────────────────────────────────────
    case msg: SendNotification      => notificationActor.forward(msg)
    case msg: BroadcastNotification => notificationActor.forward(msg)

    case unknown =>
      log.warning(s"[Server] Unhandled message: $unknown")
  }
}

object ChatServerActor {
  def props(): Props = Props(new ChatServerActor())
}
