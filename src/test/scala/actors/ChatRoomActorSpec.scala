package actors

import akka.actor.ActorSystem
import akka.testkit.{ImplicitSender, TestKit, TestProbe}
import exceptions._
import messages.Messages._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * ChatRoomActorSpec
 *
 * Verifies that ChatRoomActor:
 *  (a) replies with a correctly-typed ExceptionMsg for every known error case.
 *  (b) continues to function normally AFTER each exception.
 */
class ChatRoomActorSpec
    extends TestKit(ActorSystem("ChatRoomActorSpec-System"))
    with ImplicitSender
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  override def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  private def newRoom(name: String = "test-room") =
    system.actorOf(ChatRoomActor.props(name))

  // ── Helper: join a room and consume the Ack ──────────────────────────────
  private def join(room: akka.actor.ActorRef, clientName: String, probe: TestProbe): Unit = {
    room.tell(JoinRoom("test-room", clientName), probe.ref)
    probe.expectMsgType[Ack]
    // Consume the "has joined" system broadcast sent back to the joiner.
    probe.expectMsgType[ChatMessageReceived]
  }

  // ══════════════════════════════════════════════════════════════════════════
  //  1. ClientAlreadyInRoomException
  // ══════════════════════════════════════════════════════════════════════════

  "ChatRoomActor" should {

    "reply ExceptionMsg(ClientAlreadyInRoomException) when a client joins twice" in {
      val room  = newRoom()
      val alice = TestProbe()

      join(room, "Alice", alice)

      // Second join must fail.
      room.tell(JoinRoom("test-room", "Alice"), alice.ref)
      val ExceptionMsg(ex) = alice.expectMsgType[ExceptionMsg]
      ex shouldBe a[ClientAlreadyInRoomException]
      val typed = ex.asInstanceOf[ClientAlreadyInRoomException]
      typed.clientName shouldBe "Alice"
      typed.roomName   shouldBe "test-room"
    }

    "remain operational after a ClientAlreadyInRoomException" in {
      val room  = newRoom()
      val alice = TestProbe()
      val bob   = TestProbe()

      join(room, "Alice", alice)

      // Trigger exception.
      room.tell(JoinRoom("test-room", "Alice"), alice.ref)
      alice.expectMsgType[ExceptionMsg]

      // Room must still accept a new member.
      room.tell(JoinRoom("test-room", "Bob"), bob.ref)
      bob.expectMsgType[Ack].message should include("test-room")
    }

    // ══════════════════════════════════════════════════════════════════════
    //  2. ClientNotInRoomException
    // ══════════════════════════════════════════════════════════════════════

    "reply ExceptionMsg(ClientNotInRoomException) when sending a message without joining" in {
      val room    = newRoom()
      val intruder = TestProbe()

      room.tell(SendChatMessage("test-room", "Intruder", "can I talk?"), intruder.ref)
      val ExceptionMsg(ex) = intruder.expectMsgType[ExceptionMsg]
      ex shouldBe a[ClientNotInRoomException]
      val typed = ex.asInstanceOf[ClientNotInRoomException]
      typed.clientName shouldBe "Intruder"
      typed.roomName   shouldBe "test-room"
    }

    "remain operational after a ClientNotInRoomException" in {
      val room     = newRoom()
      val alice    = TestProbe()
      val intruder = TestProbe()

      join(room, "Alice", alice)

      // Trigger exception from intruder.
      room.tell(SendChatMessage("test-room", "Intruder", "spam"), intruder.ref)
      intruder.expectMsgType[ExceptionMsg]

      // Room must still deliver messages from legitimate members.
      room.tell(SendChatMessage("test-room", "Alice", "still here!"), alice.ref)
      alice.expectMsgType[ChatMessageReceived].text shouldBe "still here!"
    }

    // ══════════════════════════════════════════════════════════════════════
    //  3. Broadcast to multiple members works after an exception
    // ══════════════════════════════════════════════════════════════════════

    "broadcast to all remaining members after an exception occurs" in {
      val room     = newRoom("broadcast-room")
      val alice    = TestProbe()
      val bob      = TestProbe()
      val intruder = TestProbe()

      // Both legitimate users join.
      room.tell(JoinRoom("broadcast-room", "Alice"), alice.ref)
      alice.expectMsgType[Ack]
      alice.expectMsgType[ChatMessageReceived] // system join event

      room.tell(JoinRoom("broadcast-room", "Bob"), bob.ref)
      bob.expectMsgType[Ack]
      // Consume join-broadcast received by alice and bob.
      alice.expectMsgType[ChatMessageReceived]
      bob.expectMsgType[ChatMessageReceived]

      // Intruder tries to send → exception.
      room.tell(SendChatMessage("broadcast-room", "Intruder", "hacked!"), intruder.ref)
      intruder.expectMsgType[ExceptionMsg]

      // Legitimate user sends — both should receive it.
      room.tell(SendChatMessage("broadcast-room", "Alice", "hello Bob"), alice.ref)
      alice.expectMsgType[ChatMessageReceived].from shouldBe "Alice"
      bob.expectMsgType[ChatMessageReceived].from   shouldBe "Alice"
    }

    // ══════════════════════════════════════════════════════════════════════
    //  4. Multiple exceptions in a row — room keeps going
    // ══════════════════════════════════════════════════════════════════════

    "handle multiple exceptions in sequence without stopping" in {
      val room  = newRoom()
      val alice = TestProbe()
      val ghost = TestProbe()

      join(room, "Alice", alice)

      // Three consecutive exception-triggering messages.
      (1 to 3).foreach { _ =>
        room.tell(SendChatMessage("test-room", "Ghost", "?"), ghost.ref)
        ghost.expectMsgType[ExceptionMsg]
      }

      // Room actor must still be alive and process a normal message.
      room.tell(SendChatMessage("test-room", "Alice", "survivor!"), alice.ref)
      alice.expectMsgType[ChatMessageReceived].text shouldBe "survivor!"
    }
  }
}

