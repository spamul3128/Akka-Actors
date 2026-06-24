package actors

import akka.actor.ActorSystem
import akka.testkit.{ImplicitSender, TestKit, TestProbe}
import exceptions._
import messages.Messages._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * NotificationActorSpec
 *
 * Verifies that NotificationActor:
 *  (a) replies with a correctly-typed ExceptionMsg for every known error case.
 *  (b) continues to function normally AFTER each exception.
 */
class NotificationActorSpec
    extends TestKit(ActorSystem("NotificationActorSpec-System"))
    with ImplicitSender
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  override def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  private def newNotificationActor() =
    system.actorOf(NotificationActor.props())

  /** Pushes a client registry snapshot into the notification actor. */
  private def pushRegistry(
      notif: akka.actor.ActorRef,
      entries: (String, akka.actor.ActorRef)*
  ): Unit = notif ! Map(entries: _*)

  // ══════════════════════════════════════════════════════════════════════════
  //  1. NotificationTargetNotFoundException
  // ══════════════════════════════════════════════════════════════════════════

  "NotificationActor" should {

    "reply ExceptionMsg(NotificationTargetNotFoundException) for an unknown recipient" in {
      val notif = newNotificationActor()
      val probe = TestProbe()

      // Registry is empty — no clients at all.
      notif.tell(SendNotification("Ghost", "Alert", "You don't exist."), probe.ref)
      val ExceptionMsg(ex) = probe.expectMsgType[ExceptionMsg]
      ex shouldBe a[NotificationTargetNotFoundException]
      val typed = ex.asInstanceOf[NotificationTargetNotFoundException]
      typed.targetClient shouldBe "Ghost"
      typed.subject      shouldBe "Alert"
    }

    "reply ExceptionMsg(NotificationTargetNotFoundException) when target is absent from registry" in {
      val notif = newNotificationActor()
      val alice = TestProbe()
      val probe = TestProbe()

      // Register only Alice.
      pushRegistry(notif, "Alice" -> alice.ref)

      // Try to notify Bob who is not registered.
      notif.tell(SendNotification("Bob", "Ping", "hello"), probe.ref)
      val ExceptionMsg(ex) = probe.expectMsgType[ExceptionMsg]
      ex shouldBe a[NotificationTargetNotFoundException]
      ex.asInstanceOf[NotificationTargetNotFoundException].targetClient shouldBe "Bob"
    }

    "remain operational after a NotificationTargetNotFoundException" in {
      val notif  = newNotificationActor()
      val alice  = TestProbe()
      val caller = TestProbe()

      pushRegistry(notif, "Alice" -> alice.ref)

      // Trigger exception.
      notif.tell(SendNotification("Nobody", "X", "x"), caller.ref)
      caller.expectMsgType[ExceptionMsg]

      // Must still deliver to the real client.
      notif.tell(SendNotification("Alice", "Welcome", "Hello Alice!"), caller.ref)
      alice.expectMsgType[NotificationReceived].subject shouldBe "Welcome"
    }

    // ══════════════════════════════════════════════════════════════════════
    //  2. NotificationDeliveryException  (broadcast to empty registry)
    // ══════════════════════════════════════════════════════════════════════

    "reply ExceptionMsg(NotificationDeliveryException) when broadcasting with no clients" in {
      val notif = newNotificationActor()
      val probe = TestProbe()

      // Registry never populated.
      notif.tell(BroadcastNotification("Outage", "Service is down."), probe.ref)
      val ExceptionMsg(ex) = probe.expectMsgType[ExceptionMsg]
      ex shouldBe a[NotificationDeliveryException]
      ex.asInstanceOf[NotificationDeliveryException].subject shouldBe "Outage"
    }

    "remain operational after a NotificationDeliveryException" in {
      val notif  = newNotificationActor()
      val alice  = TestProbe()
      val bob    = TestProbe()
      val caller = TestProbe()

      // Trigger exception (empty registry).
      notif.tell(BroadcastNotification("Early", "Too soon."), caller.ref)
      caller.expectMsgType[ExceptionMsg]

      // Now populate the registry and try a unicast — must work.
      pushRegistry(notif, "Alice" -> alice.ref, "Bob" -> bob.ref)
      notif.tell(SendNotification("Alice", "Recovery", "We're back!"), caller.ref)
      alice.expectMsgType[NotificationReceived].subject shouldBe "Recovery"
    }

    // ══════════════════════════════════════════════════════════════════════
    //  3. Successful broadcast after prior exception
    // ══════════════════════════════════════════════════════════════════════

    "broadcast successfully to all clients after a prior exception" in {
      val notif  = newNotificationActor()
      val alice  = TestProbe()
      val bob    = TestProbe()
      val caller = TestProbe()

      // First trigger an exception.
      notif.tell(BroadcastNotification("TooEarly", "nobody here"), caller.ref)
      caller.expectMsgType[ExceptionMsg]

      // Register clients and broadcast again.
      pushRegistry(notif, "Alice" -> alice.ref, "Bob" -> bob.ref)
      notif.tell(BroadcastNotification("Maintenance", "Server restart at 02:00."), caller.ref)

      alice.expectMsgType[NotificationReceived].subject shouldBe "Maintenance"
      bob.expectMsgType[NotificationReceived].subject   shouldBe "Maintenance"
    }

    // ══════════════════════════════════════════════════════════════════════
    //  4. Multiple consecutive exceptions — actor keeps going
    // ══════════════════════════════════════════════════════════════════════

    "handle multiple consecutive exceptions without stopping" in {
      val notif  = newNotificationActor()
      val alice  = TestProbe()
      val caller = TestProbe()

      // Fire three exceptions back-to-back.
      (1 to 3).foreach { i =>
        notif.tell(SendNotification(s"Unknown$i", s"Subject$i", "body"), caller.ref)
        caller.expectMsgType[ExceptionMsg]
      }

      // Actor must still deliver to a real client.
      pushRegistry(notif, "Alice" -> alice.ref)
      notif.tell(SendNotification("Alice", "Alive", "still working"), caller.ref)
      alice.expectMsgType[NotificationReceived].body shouldBe "still working"
    }
  }
}

