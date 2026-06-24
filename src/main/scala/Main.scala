import akka.actor.{ActorRef, ActorSystem}
import messages.Messages._
import actors.{ChatServerActor, ClientActor}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.concurrent.ExecutionContext.Implicits.global

/**
 * Main – demonstration entry point
 *
 * Simulates a multi-client chat microservice scenario:
 *
 *  1.  Three clients connect: Alice, Bob, and Charlie.
 *  2.  Two chat rooms are created: "general" and "tech-talk".
 *  3.  Clients join rooms and exchange messages.
 *  4.  A private (direct) message is sent between two clients.
 *  5.  Unicast and broadcast notifications are fired.
 *  6.  A client leaves a room, then the system shuts down gracefully.
 */
object Main extends App {

  // ── Bootstrap the ActorSystem ──────────────────────────────────────────
  val system: ActorSystem = ActorSystem("ChatMicroservice")

  // ── Spawn the central server ───────────────────────────────────────────
  val server: ActorRef = system.actorOf(ChatServerActor.props(), "chat-server")

  // ── Spawn three client actors (they self-register on preStart) ─────────
  val alice:   ActorRef = system.actorOf(ClientActor.props("Alice",   server), "client-alice")
  val bob:     ActorRef = system.actorOf(ClientActor.props("Bob",     server), "client-bob")
  val charlie: ActorRef = system.actorOf(ClientActor.props("Charlie", server), "client-charlie")

  // Helper: schedule a block after `delay` milliseconds.
  def after(delayMs: Long)(block: => Unit): Unit =
    system.scheduler.scheduleOnce(delayMs.millis)(block)

  // ── Demo scenario (staggered so log output is easy to follow) ──────────

  after(500) {
    println("\n===== [Demo] Creating chat rooms =====")
    server ! CreateRoom("general")
    server ! CreateRoom("tech-talk")
  }

  after(1000) {
    println("\n===== [Demo] Clients joining rooms =====")
    alice   ! JoinRoom("general",   "Alice")
    bob     ! JoinRoom("general",   "Bob")
    charlie ! JoinRoom("general",   "Charlie")
    alice   ! JoinRoom("tech-talk", "Alice")
    bob     ! JoinRoom("tech-talk", "Bob")
  }

  after(1700) {
    println("\n===== [Demo] Chat messages in #general =====")
    alice ! SendChatMessage("general", "Alice", "Hey everyone! 👋")
    bob   ! SendChatMessage("general", "Bob",   "Hi Alice! How are you?")
  }

  after(2200) {
    println("\n===== [Demo] Chat messages in #tech-talk =====")
    alice ! SendChatMessage("tech-talk", "Alice", "Anyone working with Akka actors today?")
    bob   ! SendChatMessage("tech-talk", "Bob",   "Yes! Building a chat microservice 😄")
  }

  after(2800) {
    println("\n===== [Demo] Private (direct) message =====")
    alice ! SendPrivateMessage("Alice", "Charlie", "Hey Charlie, private message for you!")
  }

  after(3300) {
    println("\n===== [Demo] Unicast notification → Bob =====")
    server ! SendNotification("Bob", "Account Alert", "Your subscription renews tomorrow.")
  }

  after(3800) {
    println("\n===== [Demo] Broadcast notification → all clients =====")
    server ! BroadcastNotification(
      "System Maintenance",
      "The service will restart at 02:00 UTC for scheduled maintenance."
    )
  }

  after(4300) {
    println("\n===== [Demo] Charlie requests the room list =====")
    server.tell(GetRooms, charlie)
  }

  after(4800) {
    println("\n===== [Demo] Charlie leaves #general =====")
    charlie ! LeaveRoom("general", "Charlie")
  }

  after(5300) {
    println("\n===== [Demo] Alice messages #general after Charlie left =====")
    alice ! SendChatMessage("general", "Alice", "See you later, Charlie!")
  }

  // ── Error-path scenarios — exercise every custom exception ─────────────

  // t = 5 700ms : Try to register a duplicate client name  → ClientAlreadyRegisteredException
  after(5700) {
    println("\n===== [Demo] ERROR SCENARIO: duplicate registration (Alice) =====")
    server.tell(RegisterClient("Alice", alice), alice)
  }

  // t = 5 900ms : Message a non-existent room               → RoomNotFoundException
  after(5900) {
    println("\n===== [Demo] ERROR SCENARIO: message to unknown room =====")
    alice ! SendChatMessage("does-not-exist", "Alice", "hello?")
  }

  // t = 6 100ms : Chat in a room without joining            → ClientNotInRoomException
  after(6100) {
    println("\n===== [Demo] ERROR SCENARIO: Charlie messages #tech-talk without joining =====")
    charlie ! SendChatMessage("tech-talk", "Charlie", "am I even in here?")
  }

  // t = 6 300ms : Join a room twice                         → ClientAlreadyInRoomException
  after(6300) {
    println("\n===== [Demo] ERROR SCENARIO: Alice joins #general again =====")
    alice ! JoinRoom("general", "Alice")
  }

  // t = 6 500ms : Private message to an offline client      → ClientNotFoundException
  after(6500) {
    println("\n===== [Demo] ERROR SCENARIO: DM to unknown client 'Dave' =====")
    alice ! SendPrivateMessage("Alice", "Dave", "Are you there?")
  }

  // t = 6 700ms : Unicast notification to unknown client    → NotificationTargetNotFoundException
  after(6700) {
    println("\n===== [Demo] ERROR SCENARIO: notification to unknown client =====")
    server ! SendNotification("Ghost", "Hello", "You don't exist.")
  }

  after(7500) {
    println("\n===== [Demo] Shutting down the ActorSystem =====")
    system.terminate()
  }

  // Block the main thread until the ActorSystem has fully terminated.
  Await.result(system.whenTerminated, 15.seconds)
  println("\n===== [Demo] ActorSystem terminated. Goodbye! =====")
}
