package actors

import akka.actor.{Actor, ActorLogging, ActorRef, Props}
import exceptions._
import messages.Messages._

/**
 * NotificationActor — routes unicast and broadcast notifications.
 *
 * Defensive try-catch wraps every message so that any unexpected exception
 * is caught and logged without crashing the actor.
 */
class NotificationActor extends Actor with ActorLogging {

  private var clientRegistry: Map[String, ActorRef] = Map.empty

  override def receive: Receive = {
    case msg => try { handleMessage(msg) } catch {
      case ex: ChatServiceException =>
        log.error(ex, s"[NotificationActor] Caught ChatServiceException: ${ex.getMessage}")
        sender() ! ExceptionMsg(ex)
      case ex: Exception =>
        log.error(ex, s"[NotificationActor] Caught unexpected exception: ${ex.getMessage}")
        sender() ! ErrorMsg(s"Notification error: ${ex.getMessage}")
    }
  }

  private def handleMessage(msg: Any): Unit = msg match {

    case registry: Map[_, _] =>
      clientRegistry = registry.asInstanceOf[Map[String, ActorRef]]
      log.debug(s"[NotificationActor] Registry updated: ${clientRegistry.keys.mkString(", ")}")

    case SendNotification(to, subject, body) =>
      clientRegistry.get(to) match {
        case Some(ref) =>
          ref ! NotificationReceived(subject, body)
          log.info(s"[Notification] Unicast → '$to' | Subject: '$subject'")
        case None =>
          val ex = NotificationTargetNotFoundException(to, subject)
          log.warning(s"[Notification] ${ex.getMessage}")
          sender() ! ExceptionMsg(ex)
      }

    case BroadcastNotification(subject, body) =>
      if (clientRegistry.isEmpty) {
        val ex = NotificationDeliveryException(subject)
        log.warning(s"[Notification] ${ex.getMessage}")
        sender() ! ExceptionMsg(ex)
      } else {
        log.info(s"[Notification] Broadcasting to ${clientRegistry.size} client(s) | Subject: '$subject'")
        clientRegistry.values.foreach(_ ! NotificationReceived(subject, body))
      }

    case unknown =>
      log.warning(s"[NotificationActor] Unhandled message: $unknown")
  }
}

object NotificationActor {
  def props(): Props = Props(new NotificationActor())
}
