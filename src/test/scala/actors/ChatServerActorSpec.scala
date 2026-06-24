package actors

import akka.actor.{ActorSystem, Props}
import akka.testkit.{ImplicitSender, TestKit, TestProbe}
import exceptions._
import messages.Messages._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

/**
 * ChatServerActorSpec
 *
 * Verifies that ChatServerActor:
 *  (a) replies with a correctly-typed ExceptionMsg for every known error case.
 *  (b) continues serving requests normally AFTER each exception
 *      (i.e. the actor does NOT stop or restart).
 */
class ChatServerActorSpec
    extends TestKit(ActorSystem("ChatServerActorSpec-System"))
    with ImplicitSender
    with AnyWordSpecLike
    with Matchers
    with BeforeAndAfterAll {

  override def afterAll(): Unit = TestKit.shutdownActorSystem(system)

  // ── Helpers ─────────────────────────────────────────────────────────────

  /** Spawns a fresh ChatServerActor for each test to keep state isolated. */
  private def newServer() = system.actorOf(ChatServerActor.props())

  /** Registers a probe as a named client; asserts the Ack is received. */
  private def register(server: akka.actor.ActorRef, name: String, probe: TestProbe): Unit = {
    server.tell(RegisterClient(name, probe.ref), probe.ref)
    probe.expectMsgType[Ack]
  }

  // ══════════════════════════════════════════════════════════════════════════
  //  1. ClientAlreadyRegisteredException
  // ══════════════════════════════════════════════════════════════════════════

  "ChatServerActor" should {

    "reply ExceptionMsg(ClientAlreadyRegisteredException) when the same name registers twice" in {
      val server = newServer()
      val probe  = TestProbe()

      // First registration — must succeed.
      server.tell(RegisterClient("Alice", probe.ref), probe.ref)
      probe.expectMsgType[Ack]

      // Second registration with the same name — must fail with typed exception.
      server.tell(RegisterClient("Alice", probe.ref), probe.ref)
      val ExceptionMsg(ex) = probe.expectMsgType[ExceptionMsg]
      ex shouldBe a[ClientAlreadyRegisteredException]
      ex.asInstanceOf[ClientAlreadyRegisteredException].clientName shouldBe "Alice"
    }

    "remain operational after a ClientAlreadyRegisteredException" in {
      val server = newServer()
      val alice  = TestProbe()
      val bob    = TestProbe()

      register(server, "Alice", alice)

      // Trigger exception.
      server.tell(RegisterClient("Alice", alice.ref), alice.ref)
      alice.expectMsgType[ExceptionMsg]

      // Server must still register a new client normally.
      server.tell(RegisterClient("Bob", bob.ref), bob.ref)
      bob.expectMsgType[Ack].message should include("Bob")
    }

    // ══════════════════════════════════════════════════════════════════════
    //  2. ClientNotFoundException  (private message to unknown client)
    // ══════════════════════════════════════════════════════════════════════

    "reply ExceptionMsg(ClientNotFoundException) when DMing an offline client" in {
      val server = newServer()
      val alice  = TestProbe()

      register(server, "Alice", alice)

      server.tell(SendPrivateMessage("Alice", "Ghost", "hello?"), alice.ref)
      val ExceptionMsg(ex) = alice.expectMsgType[ExceptionMsg]
      ex shouldBe a[ClientNotFoundException]
      ex.asInstanceOf[ClientNotFoundException].clientName shouldBe "Ghost"
    }

    "remain operational after a ClientNotFoundException" in {
      val server = newServer()
      val alice  = TestProbe()
      val bob    = TestProbe()

      register(server, "Alice", alice)
      register(server, "Bob",   bob)

      // Trigger exception.
      server.tell(SendPrivateMessage("Alice", "NoOne", "?"), alice.ref)
      alice.expectMsgType[ExceptionMsg]

      // Server must still route a DM to a real client.
      server.tell(SendPrivateMessage("Alice", "Bob", "are you there?"), alice.ref)
      bob.expectMsgType[PrivateMessageReceived].text shouldBe "are you there?"
    }

    // ══════════════════════════════════════════════════════════════════════
    //  3. RoomNotFoundException  (send to non-existent room)
    // ══════════════════════════════════════════════════════════════════════

    "reply ExceptionMsg(RoomNotFoundException) when messaging a non-existent room" in {
      val server = newServer()
      val alice  = TestProbe()

      register(server, "Alice", alice)

      server.tell(SendChatMessage("void", "Alice", "hello"), alice.ref)
      val ExceptionMsg(ex) = alice.expectMsgType[ExceptionMsg]
      ex shouldBe a[RoomNotFoundException]
      ex.asInstanceOf[RoomNotFoundException].roomName shouldBe "void"
    }

    "reply ExceptionMsg(RoomNotFoundException) when leaving a non-existent room" in {
      val server = newServer()
      val alice  = TestProbe()

      register(server, "Alice", alice)

      server.tell(LeaveRoom("void", "Alice"), alice.ref)
      val ExceptionMsg(ex) = alice.expectMsgType[ExceptionMsg]
      ex shouldBe a[RoomNotFoundException]
    }

    "remain operational after a RoomNotFoundException" in {
      val server = newServer()
      val alice  = TestProbe()

      register(server, "Alice", alice)

      // Trigger exception.
      server.tell(SendChatMessage("nowhere", "Alice", "?"), alice.ref)
      alice.expectMsgType[ExceptionMsg]

      // Server must still create a real room.
      server.tell(CreateRoom("general"), alice.ref)
      alice.expectMsgType[Ack].message should include("general")
    }

    // ══════════════════════════════════════════════════════════════════════
    //  4. GetRooms still works after multiple exceptions
    // ══════════════════════════════════════════════════════════════════════

    "still return the room list after multiple exceptions" in {
      val server = newServer()
      val alice  = TestProbe()

      register(server, "Alice", alice)
      server.tell(CreateRoom("lounge"), alice.ref)
      alice.expectMsgType[Ack]

      // Fire two exceptions back-to-back.
      server.tell(SendChatMessage("x", "Alice", "?"), alice.ref)
      alice.expectMsgType[ExceptionMsg]
      server.tell(SendPrivateMessage("Alice", "Dave", "?"), alice.ref)
      alice.expectMsgType[ExceptionMsg]

      // Room list must still be correct.
      server.tell(GetRooms, alice.ref)
      alice.expectMsgType[RoomList].rooms should contain("lounge")
    }
  }
}

