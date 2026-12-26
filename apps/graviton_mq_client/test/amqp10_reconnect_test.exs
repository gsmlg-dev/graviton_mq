defmodule GravitonMQ.AMQP10Client.ReconnectTest do
  use ExUnit.Case, async: false

  alias GravitonMQ.AMQP10.{Error, Value}
  alias GravitonMQ.Client.AMQP10.{Config, Reconnect}
  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQ.AMQP10.Codec.{Frame, Performative}

  alias GravitonMQ.AMQP10.Performative.{
    Attach,
    Begin,
    Close,
    Detach,
    Disposition,
    End,
    Flow,
    Open,
    Transfer
  }

  alias GravitonMQ.AMQP10.Outcome.Accepted
  alias GravitonMQ.AMQP10.Terminus.{Source, Target}
  alias GravitonMQ.AMQP10.Codec.Limits
  alias GravitonMQ.AMQP10.Codec.SASL, as: SASLCodec
  alias GravitonMQ.AMQP10.Frame, as: Envelope
  alias GravitonMQ.AMQP10.SASL.{Init, Mechanisms, Outcome, Plain}

  @header <<"AMQP", 0, 1, 0, 0>>
  @sasl <<"AMQP", 3, 1, 0, 0>>

  describe "configuration" do
    test "duplicate connection options cannot bind a checkpoint to a different Open hostname" do
      opts = [container_id: "client", observer: self(), hostname: "one"]
      assert {:ok, _} = Config.build(opts)
      assert {:error, :invalid_options} = Config.build(opts ++ [hostname: "two"])
      assert {:error, :invalid_options} = Config.build(opts ++ [container_id: "client"])
    end

    test "fresh receiver credit is opt-in and requires bounded positive budgets" do
      assert {:ok, %{reconnect_credit: nil}} = Config.build(container_id: "c", observer: self())

      assert {:ok, %{reconnect_credit: {2, 4096}}} =
               Config.build(container_id: "c", observer: self(), reconnect_credit: {2, 4096})

      for credit <- [true, 1, {1}, {0, 1}, {1, -1}, {1.0, 1}, {1, :infinity}, {1, 0x8000_0000}] do
        assert {:error, :invalid_options} =
                 Config.build(container_id: "c", observer: self(), reconnect_credit: credit)
      end
    end

    test "reconnect mirrors the MQTT policy bounds and defaults to one connection" do
      assert {:ok, %{reconnect: %{max_attempts: 0, delay: 250, max_delay: 5_000}}} =
               Config.build(container_id: "c", observer: self())

      assert {:ok, %{reconnect: %{max_attempts: 100, delay: 1, max_delay: 60_000}}} =
               Config.build(
                 container_id: "c",
                 observer: self(),
                 reconnect: [max_attempts: 100, delay: 1, max_delay: 60_000]
               )

      for reconnect <- [
            [max_attempts: -1],
            [max_attempts: 101],
            [max_attempts: :infinity],
            [delay: 0],
            [delay: 60_001],
            [delay: 500, max_delay: 499],
            [max_delay: 60_001],
            [jitter: true],
            :yes,
            [{"delay", 1}]
          ] do
        assert {:error, :invalid_options} =
                 Config.build(container_id: "c", observer: self(), reconnect: reconnect)
      end
    end
  end

  describe "policy" do
    test "the delay before attempt n is min(max_delay, delay * 2^(n-1)) without jitter" do
      policy = %{max_attempts: 10, delay: 250, max_delay: 5_000}

      assert Enum.map(1..7, &Reconnect.delay(policy, &1)) ==
               [250, 500, 1_000, 2_000, 4_000, 5_000, 5_000]

      assert Reconnect.delay(%{policy | delay: 60_000, max_delay: 60_000}, 100) == 60_000
      # The exponent cap matters: an uncapped 2^99 would be computed first.
      assert Reconnect.delay(%{delay: 1, max_delay: 60_000}, 100) == 60_000
    end

    test "transient losses retry and terminal failures stop" do
      forced = %Error{condition: Value.symbol("amqp:connection:forced")}
      denied = %Error{condition: Value.symbol("amqp:unauthorized-access")}

      for reason <- [
            :closed,
            {:transport, :econnreset},
            {:write_failed, {:error, :timeout}},
            {:connect, :econnrefused},
            {:connect, :timeout},
            {:connect, :nxdomain},
            {:connect, :closed},
            :sasl_timeout,
            {:sasl, :sys_temp},
            :normal,
            {:peer_close, forced}
          ] do
        assert Reconnect.classify(reason, nil) == :retry, inspect(reason)
      end

      for reason <- [
            {:sasl, :auth},
            {:sasl, :sys},
            {:sasl, :sys_perm},
            {:sasl, {:unknown, 9}},
            :sasl_not_offered,
            :sasl_mechanism_not_offered,
            :sasl_protocol_error,
            :invalid_sasl_credentials,
            {:connect, {:tls_alert, :unknown_ca}},
            {:connect, :transport_error},
            {:write_failed, {:error, {:encode, :limit_exceeded, :frame_size_limit}}},
            {:decode_error, :input_buffer_limit},
            {:peer_close, denied},
            :owner_stopped,
            :close_timeout
          ] do
        assert Reconnect.classify(reason, nil) == :stop, inspect(reason)
      end

      # D1: a locally initiated Close is classified by its recorded cause.
      for reason <- [:normal, :close_timeout, :closed] do
        assert Reconnect.classify(reason, :idle_timeout) == :retry
        assert Reconnect.classify(reason, :open_timeout) == :retry
        assert Reconnect.classify(reason, :host_close) == :stop
        assert Reconnect.classify(reason, :protocol) == :stop
      end
    end
  end

  describe "shell" do
    test "the default policy keeps one connection and a stopped, inspectable owner" do
      {listener, client} = client!([])
      socket = handshake!(listener, client)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:disconnected, :closed}}, 1_000
      refute_receive {:graviton_mq, ^client, {:reconnecting, _}}, 100
      refute_received {:graviton_mq, ^client, {:reconnect_exhausted, _}}

      assert %{owner: :stopped, phase: :closed, attempt: 0, next_retry_ms: nil} =
               Client.status(client)

      assert {:error, :closed} = Client.open_session(client, 1)
      assert {:error, :timeout} = :gen_tcp.accept(listener, 200)
    end

    test "a transport loss reconnects on a fresh generation and fences old deliveries" do
      {listener, client} = client!(reconnect: [max_attempts: 3, delay: 300, max_delay: 300])
      socket = handshake!(listener, client)
      assert %{owner: :active, generation: 0} = Client.status(client)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:disconnected, :closed}}, 1_000
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000

      assert %{owner: :offline, attempt: 1, next_retry_ms: remaining} = Client.status(client)
      assert remaining in 0..300
      # Nothing is queued and nothing claims success while offline.
      assert {:error, :disconnected} = Client.open_session(client, 1)

      assert {:error, :disconnected} =
               Client.request(client, 1, {Value.string("l"), :receiver}, 1, 1)

      socket = handshake!(listener, client)

      assert %{owner: :active, generation: 1, attempt: 0, next_retry_ms: nil} =
               Client.status(client)

      # A generation-0 delivery reference never reaches the new connection.
      assert {:error, :stale_delivery} =
               Client.settle(
                 client,
                 {client, 1, {0, 1, 0, 0, 0}},
                 %GravitonMQ.AMQP10.Outcome.Accepted{}
               )

      assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
    end

    test "peer Close is retried only for connection:forced or an unrequested error-less Close" do
      for {error, action} <- [
            {%Error{condition: Value.symbol("amqp:connection:forced")}, :retry},
            {nil, :retry},
            {%Error{condition: Value.symbol("amqp:unauthorized-access")}, :stop}
          ] do
        {listener, client} = client!(reconnect: [max_attempts: 1, delay: 20, max_delay: 20])
        socket = handshake!(listener, client)
        :ok = :gen_tcp.send(socket, frame(%Close{error: error}))
        assert_receive {:graviton_mq, ^client, {:disconnected, _}}, 1_000

        case action do
          :retry ->
            assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
            handshake!(listener, client)

          :stop ->
            refute_receive {:graviton_mq, ^client, {:reconnecting, _}}, 100
            assert %{owner: :stopped} = Client.status(client)
        end
      end
    end

    test "a host close is final" do
      {listener, client} = client!(reconnect: [max_attempts: 3, delay: 20, max_delay: 20])
      socket = handshake!(listener, client)
      assert {:ok, closing} = Client.close(client)
      assert %Close{error: nil} = recv_pdu!(socket)
      :ok = :gen_tcp.send(socket, frame(%Close{}))
      assert_receive {:graviton_mq, ^client, {:operation, ^closing, {:ok, :closed}}}, 1_000
      assert_receive {:graviton_mq, ^client, {:disconnected, :normal}}, 1_000
      refute_receive {:graviton_mq, ^client, {:reconnecting, _}}, 100
      assert %{owner: :stopped} = Client.status(client)
    end

    test "the budget resets only when the peer's Open arrives and exhaustion is reported" do
      {listener, client} = client!(reconnect: [max_attempts: 2, delay: 20, max_delay: 20])
      socket = handshake!(listener, client)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000

      # TCP is accepted but the peer never sends Open: no reset.
      {:ok, refused} = :gen_tcp.accept(listener, 1_000)
      :ok = :gen_tcp.close(refused)
      assert_receive {:graviton_mq, ^client, {:reconnecting, 2}}, 1_000

      {:ok, refused} = :gen_tcp.accept(listener, 1_000)
      :ok = :gen_tcp.close(refused)
      assert_receive {:graviton_mq, ^client, {:reconnect_exhausted, 2}}, 1_000
      assert %{owner: :stopped, next_retry_ms: nil} = Client.status(client)
      assert %{socket: nil, retry: nil, timers: timers} = :sys.get_state(client)
      assert timers == %{}
      assert {:error, :timeout} = :gen_tcp.accept(listener, 200)
    end

    test "backoff gaps follow the formula" do
      {listener, client} = client!(reconnect: [max_attempts: 4, delay: 40, max_delay: 100])
      socket = handshake!(listener, client)
      :ok = :gen_tcp.close(socket)

      accepted =
        for _ <- 1..4 do
          {:ok, refused} = :gen_tcp.accept(listener, 2_000)
          at = System.monotonic_time(:millisecond)
          :ok = :gen_tcp.close(refused)
          at
        end

      gaps = accepted |> Enum.chunk_every(2, 1, :discard) |> Enum.map(fn [a, b] -> b - a end)

      # Gap k separates attempts k+1 and k+2: delay(k+1) = 80, 100, 100.
      for {gap, minimum} <- Enum.zip(gaps, [80, 100, 100]) do
        assert gap >= minimum, "gap #{gap} ms < #{minimum} ms"
        assert gap <= minimum + 500, "gap #{gap} ms is far above #{minimum} ms"
      end

      assert_receive {:graviton_mq, ^client, {:reconnect_exhausted, 4}}, 1_000
    end

    test "close/1 while offline stops at once; observer death while offline stops the owner" do
      {listener, client} = client!(reconnect: [max_attempts: 3, delay: 5_000, max_delay: 5_000])
      socket = handshake!(listener, client)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
      assert {:ok, closing} = Client.close(client)
      assert_receive {:graviton_mq, ^client, {:operation, ^closing, {:ok, :closed}}}, 100
      assert %{owner: :stopped, next_retry_ms: nil} = Client.status(client)
      assert {:error, :timeout} = :gen_tcp.accept(listener, 200)

      observer = spawn(fn -> receive(do: (:stop -> :ok)) end)

      {listener, client} =
        client!(observer: observer, reconnect: [max_attempts: 3, delay: 5_000, max_delay: 5_000])

      {:ok, socket} = :gen_tcp.accept(listener, 1_000)
      assert {:ok, @header} = :gen_tcp.recv(socket, 8, 1_000)
      assert %Open{} = recv_pdu!(socket)
      :ok = :gen_tcp.send(socket, @header <> frame(open()))
      eventually!(fn -> Client.status(client).owner == :active end)
      monitor = Process.monitor(client)
      assert %{owner: :active} = Client.status(client)
      :ok = :gen_tcp.close(socket)
      eventually!(fn -> Client.status(client).owner == :offline end)
      send(observer, :stop)
      assert_receive {:DOWN, ^monitor, :process, ^client, :normal}, 1_000
    end

    test "a receive idle timeout against a silent peer reconnects" do
      {listener, client} =
        client!(
          idle_timeout_ms: 200,
          close_timeout_ms: 50,
          reconnect: [max_attempts: 1, delay: 20, max_delay: 20]
        )

      socket = handshake!(listener, client)
      assert %Close{} = recv_pdu!(socket, 2_000)
      assert_receive {:graviton_mq, ^client, {:disconnected, :close_timeout}}, 1_000
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
      handshake!(listener, client)
    end

    test "a host close during an idle-timeout Close is still final" do
      {listener, client} =
        client!(
          idle_timeout_ms: 200,
          close_timeout_ms: 300,
          reconnect: [max_attempts: 1, delay: 20, max_delay: 20]
        )

      socket = handshake!(listener, client)
      assert %Close{} = recv_pdu!(socket, 2_000)
      assert {:ok, closing} = Client.close(client)
      refute_receive {:graviton_mq, ^client, {:operation, ^closing, _}}, 100
      assert_receive {:graviton_mq, ^client, {:disconnected, :close_timeout}}, 1_000
      assert_receive {:graviton_mq, ^client, {:operation, ^closing, {:ok, :closed}}}, 100
      refute_receive {:graviton_mq, ^client, {:reconnecting, _}}, 200
      assert %{owner: :stopped} = Client.status(client)
      assert {:error, :timeout} = :gen_tcp.accept(listener, 100)
    end
  end

  describe "receiver Session replacement" do
    test "partial bytes are discarded and only common tags replay after End on the same socket" do
      {_listener, client, socket, link} =
        resumable_receiver!(true,
          max_sessions: 1,
          reconnect_credit: {1, 1024}
        )

      [missing, partial, unknown] = Enum.map(~w(missing partial unknown), &Value.binary/1)
      old = delivery!(client, socket, link, missing, false)
      assert {:ok, _} = Client.request(client, 1, link, 1, 1024)
      assert %Flow{link_credit: %Value{value: 1}} = recv_pdu!(socket)
      send_fragment!(socket, 1, partial, "discard-this-prefix")
      assert %Flow{handle: nil} = recv_pdu!(socket)
      assert {:ok, ref} = Client.replace_session(client, 1, 2)
      assert %End{} = recv_pdu!(socket)
      assert %{owner: :restoring, restoring: 2} = Client.status(client)
      assert {:error, :restoring} = Client.replace_session(client, 1, 3)
      assert {:error, :restoring} = Client.open_session(client, 3)
      assert {:error, :restoring} = Client.request(client, 2, link, 1, 1024)
      assert {:error, :stale_delivery} = Client.settle(client, old, %Accepted{})
      assert [] == drain_frames(socket)

      :ok = :gen_tcp.send(socket, frame(%End{}))
      assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:ok, 1}}}, 1_000
      assert {0, %Begin{}} = recv_frame!(socket)
      :ok = :gen_tcp.send(socket, begin_frame(0))
      assert %Attach{} = local = recv_pdu!(socket)
      assert local.unsettled == unsettled([missing, partial])

      :ok =
        :gen_tcp.send(
          socket,
          partner_reply(%{local | unsettled: unsettled([unknown, partial])}, :receiver, 9)
        )

      assert_receive {:graviton_mq, ^client, {:restored, {:link, 2, ^link}, {:ok, ^link}}}, 1_000

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 2, failed: 0}}},
                     1_000

      refute_received {:graviton_mq, ^client, {:delivery, _, _, _, _, _}}
      assert [] == drain_frames(socket)

      raw = transfer!(client, socket, link, partial, true, false, 0, 2)

      assert_receive {:graviton_mq, ^client,
                      {:delivery, fresh, 2, ^link, ^raw, %{delivery_tag: ^partial, resumed: true}}},
                     1_000

      assert %Flow{handle: nil} = recv_pdu!(socket)
      assert {:ok, _} = Client.settle(client, fresh, %Accepted{})
      assert %Disposition{first: %Value{value: 0}} = recv_pdu!(socket)
    end

    test "an End error cancels replacement without opening another Session" do
      {_listener, client, socket, _link} = resumable_receiver!()
      assert {:ok, ref} = Client.replace_session(client, 1, 2)
      assert %End{} = recv_pdu!(socket)
      error = %Error{condition: Value.symbol("amqp:unauthorized-access")}
      :ok = :gen_tcp.send(socket, frame(%End{error: error}))
      assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:error, {:peer_end, _}}}}, 1_000
      assert %{owner: :active, sessions: 0, intent: %{sessions: 0}} = Client.status(client)
      assert [] == drain_frames(socket)
    end

    test "a late End restores once and reserves the replacement ID against local and peer Begins" do
      {_listener, client, socket, link} =
        resumable_receiver!(false, operation_timeout_ms: 500, close_timeout_ms: 5_000)

      assert {:ok, ref} = Client.replace_session(client, 1, 0)
      assert %End{} = recv_pdu!(socket)
      assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:unknown, :timeout}}}, 2_000
      assert {:error, :restoring} = Client.open_session(client, 0)
      assert {:error, :restoring} = Client.end_session(client, 0)
      assert [] == drain_frames(socket)

      # The next peer-initiated Session would normally be assigned 0.
      peer = %Begin{
        next_outgoing_id: Value.uint(0),
        incoming_window: Value.uint(16),
        outgoing_window: Value.uint(16)
      }

      :ok = :gen_tcp.send(socket, frame(peer, 1))
      assert {1, %Begin{remote_channel: %Value{value: 1}}} = recv_frame!(socket)
      assert_receive {:graviton_mq, ^client, {:session_opened, 2}}, 1_000
      :ok = :gen_tcp.send(socket, frame(%End{}))
      assert {0, %Begin{}} = recv_frame!(socket)
      :ok = :gen_tcp.send(socket, begin_frame(0))
      accept_receiver!(socket)
      assert_receive {:graviton_mq, ^client, {:restored, {:link, 0, ^link}, {:ok, ^link}}}, 1_000

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 2, failed: 0}}},
                     1_000

      refute_received {:graviton_mq, ^client, {:operation, ^ref, _}}
    end

    test "a late End error retracts the reserved identity without opening another Session" do
      {_listener, client, socket, _link} =
        resumable_receiver!(false, operation_timeout_ms: 500, close_timeout_ms: 5_000)

      assert {:ok, ref} = Client.replace_session(client, 1, 2)
      assert %End{} = recv_pdu!(socket)
      assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:unknown, :timeout}}}, 2_000
      error = %Error{condition: Value.symbol("amqp:unauthorized-access")}
      :ok = :gen_tcp.send(socket, frame(%End{error: error}))
      assert_receive {:graviton_mq, ^client, {:session_ended, 1, _}}, 1_000
      assert %{owner: :active, sessions: 0, intent: %{sessions: 0}} = Client.status(client)
      refute_received {:graviton_mq, ^client, {:operation, ^ref, _}}
      assert [] == drain_frames(socket)
    end

    @tag :tmp_dir
    test "End timeout followed by transport loss keeps the replacement and its unsettled tag", %{
      tmp_dir: dir
    } do
      {listener, client, socket, link} =
        resumable_receiver!(true,
          operation_timeout_ms: 500,
          close_timeout_ms: 5_000,
          persistence: [directory: dir]
        )

      tag = Value.binary("held")
      delivery!(client, socket, link, tag, false)
      assert {:ok, ref} = Client.replace_session(client, 1, 2)
      assert %End{} = recv_pdu!(socket)
      checkpoint = File.read!(Path.join(dir, "checkpoint"))
      assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:unknown, :timeout}}}, 2_000
      assert %{owner: :restoring, intent: %{sessions: 1, links: 1}} = Client.status(client)
      assert File.read!(Path.join(dir, "checkpoint")) == checkpoint

      socket =
        restore_receiver!(listener, client, socket, unsettled([tag]), unsettled([tag]), true)

      assert_receive {:graviton_mq, ^client, {:restored, {:session, 2}, {:ok, 2}}}, 1_000
      refute_received {:graviton_mq, ^client, {:operation, ^ref, _}}
      assert [] == drain_frames(socket)
    end

    test "transport loss during End restores only the replacement declaration" do
      {listener, client, socket, link} = resumable_receiver!()
      tag = Value.binary("unsettled")
      delivery!(client, socket, link, tag, false)
      assert {:ok, ref} = Client.replace_session(client, 1, 2)
      assert %End{} = recv_pdu!(socket)
      socket = restore_receiver!(listener, client, socket, unsettled([tag]), unsettled([tag]))
      assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:unknown, _}}}, 1_000
      assert_receive {:graviton_mq, ^client, {:restored, {:session, 2}, {:ok, 2}}}, 1_000
      refute_received {:graviton_mq, ^client, {:restored, {:session, 1}, _}}
      assert [] == drain_frames(socket)
    end
  end

  describe "restoration" do
    test "host tags are rejected and reconnect never exposes an unsettled tag to a changed peer" do
      {listener, client, socket, link} = resumable_receiver!()

      for tags <- [nil, [], [Value.binary("forged")]] do
        assert {:error, :attach_not_admitted} =
                 Client.attach(client, 1, "forged", :receiver,
                   address: Value.string("q"),
                   resume_timeout: 30,
                   resume_tags: tags
                 )
      end

      delivery!(client, socket, link, Value.binary("private"), false)
      delivery!(client, socket, link, Value.binary("also-private"), false, 1)
      socket = restore_session!(listener, client, socket, "different-peer")

      assert_receive {:graviton_mq, ^client,
                      {:restored, {:link, 1, ^link}, {:error, :remote_container_changed}}},
                     1_000

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 1, failed: 1}}},
                     1_000

      assert %{intent: %{sessions: 1, links: 0}} = Client.status(client)
      assert [] == drain_frames(socket)
    end

    test "durability requires a resumable receiver and a matching Source on reconnect" do
      {listener, client, socket, link} = resumable_receiver!(true)

      for {role, options} <- [
            {:receiver, [durable_terminus: true]},
            {:sender, [durable_terminus: true, resume_timeout: 30]},
            {:receiver, [durable_terminus: 2, resume_timeout: 30]}
          ] do
        assert {:error, :attach_not_admitted} =
                 Client.attach(
                   client,
                   1,
                   "invalid",
                   role,
                   [address: Value.string("q")] ++ options
                 )
      end

      socket = restore_session!(listener, client, socket, "peer")
      assert %Attach{source: %Source{durable: %Value{value: 2}}} = local = recv_pdu!(socket)
      downgraded = put_in(local.source.durable, Value.uint(0))
      :ok = :gen_tcp.send(socket, partner_reply(downgraded, :receiver, 9))

      assert_receive {:graviton_mq, ^client,
                      {:restored, {:link, 1, ^link}, {:error, :unsupported_link}}},
                     1_000

      assert %Detach{} = recv_pdu!(socket)
      assert %{intent: %{sessions: 1, links: 0}} = Client.status(client)
    end

    test "durable recovery reconciles, aborts and settles only matching tags across losses" do
      {listener, client, socket, link} = resumable_receiver!(true)
      [a, _b, c, d] = tags = Enum.map(~w(a b c d), &Value.binary/1)

      [first, second, _, fourth] =
        for {tag, id} <- Enum.with_index(tags),
            do: delivery!(client, socket, link, tag, false, id)

      assert {:ok, operation} = Client.settle(client, second, %Accepted{})
      assert_receive {:graviton_mq, ^client, {:operation, ^operation, {:ok, %Accepted{}}}}, 1_000
      assert %Disposition{first: %Value{value: 1}} = recv_pdu!(socket)

      # The peer has lost c. Replay d first, abort a and disconnect before settling d.
      socket =
        restore_receiver!(listener, client, socket, unsettled([a, c, d]), unsettled([d, a]), true)

      replay = delivery!(client, socket, link, d, true)
      assert {:error, :stale_delivery} = Client.settle(client, first, %Accepted{})
      assert {:error, :stale_delivery} = Client.settle(client, fourth, %Accepted{})
      transfer!(client, socket, link, a, true, true, 1)
      assert_receive {:graviton_mq, ^client, {:session, 1, {:aborted, ^link, 1}}}, 1_000
      refute_received {:graviton_mq, ^client, {:session, 1, {:resume_aborted, _, _}}}

      socket = restore_receiver!(listener, client, socket, unsettled([d]), unsettled([d]), true)
      current = delivery!(client, socket, link, d, true)
      assert {:error, :stale_delivery} = Client.settle(client, replay, %Accepted{})
      assert {:ok, operation} = Client.settle(client, current, %Accepted{})
      assert_receive {:graviton_mq, ^client, {:operation, ^operation, {:ok, %Accepted{}}}}, 1_000
      assert %Disposition{first: %Value{value: 0}} = recv_pdu!(socket)
      restore_receiver!(listener, client, socket, unsettled([]), unsettled([]), true)
    end

    test "all 16 tags are restored together and further credit waits for settlement" do
      {listener, client, socket, link} = resumable_receiver!(true)
      tags = for id <- 0..15, do: Value.binary(<<id>>)

      for {tag, id} <- Enum.with_index(tags), do: delivery!(client, socket, link, tag, false, id)
      assert {:error, :demand_not_admitted} = Client.request(client, 1, link, 1, 1024)

      map = unsettled(tags)
      socket = restore_receiver!(listener, client, socket, map, map, true)
      replay = delivery!(client, socket, link, List.last(tags), true)
      assert {:ok, operation} = Client.settle(client, replay, %Accepted{})
      assert_receive {:graviton_mq, ^client, {:operation, ^operation, {:ok, %Accepted{}}}}, 1_000
      assert %Disposition{} = recv_pdu!(socket)
      remaining = unsettled(Enum.take(tags, 15))
      restore_receiver!(listener, client, socket, remaining, remaining, true)
    end

    test "an oversized recovery map fails restoration without sending a truncated Attach" do
      {listener, client, socket, link} = resumable_receiver!(true)

      # The peer advertises a 512-byte frame limit. Even just the tags fill that frame.
      for id <- 0..15 do
        delivery!(client, socket, link, Value.binary(<<id::256>>), false, id)
      end

      # A voluntary replacement can be declined without losing the live Session.
      assert {:error, :replacement_not_admitted} = Client.replace_session(client, 1, 2)
      assert %{owner: :active, sessions: 1, intent: %{links: 1}} = Client.status(client)
      assert [] == drain_frames(socket)

      socket = restore_session!(listener, client, socket, "peer")

      assert_receive {:graviton_mq, ^client,
                      {:restored, {:link, 1, ^link}, {:error, :attach_not_admitted}}},
                     1_000

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 1, failed: 1}}},
                     1_000

      assert [] == drain_frames(socket)
    end

    test "a missing peer recovery map fails restoration without a fresh Attach" do
      {listener, client, socket, link} = resumable_receiver!()
      socket = restore_session!(listener, client, socket, "peer")
      assert %Attach{unsettled: %Value{type: :map, value: []}} = local = recv_pdu!(socket)
      :ok = :gen_tcp.send(socket, partner_reply(%{local | unsettled: nil}, :receiver, 9))

      assert_receive {:graviton_mq, ^client,
                      {:restored, {:link, 1, ^link}, {:error, :unsupported_link}}},
                     1_000

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 1, failed: 1}}},
                     1_000

      assert %{intent: %{sessions: 1, links: 0}} = Client.status(client)
      assert %Detach{} = recv_pdu!(socket)
      assert [] == drain_frames(socket)
    end

    test "the common tag survives reconnect before replay and clears on receiver settlement" do
      {listener, client, socket, link} = resumable_receiver!()
      tag = Value.binary("outstanding")
      old = delivery!(client, socket, link, tag, false)
      assert {:error, :settlement_not_admitted} = Client.settle(client, old, :invalid)
      map = Value.map([{tag, Value.null()}])

      socket = restore_receiver!(listener, client, socket, map, map)
      assert {:error, :stale_delivery} = Client.settle(client, old, %Accepted{})
      socket = restore_receiver!(listener, client, socket, map, map)
      current = delivery!(client, socket, link, tag, true)
      refute old == current
      assert {:ok, settlement} = Client.settle(client, current, %Accepted{})
      assert_receive {:graviton_mq, ^client, {:operation, ^settlement, {:ok, %Accepted{}}}}, 1_000
      assert %Disposition{} = recv_pdu!(socket)
      restore_receiver!(listener, client, socket, Value.map([]), Value.map([]))
    end

    test "an aborted replay clears the cached tag even without a new host settlement" do
      {listener, client, socket, link} = resumable_receiver!()
      tag = Value.binary("aborted")
      delivery!(client, socket, link, tag, false)
      map = Value.map([{tag, Value.null()}])
      socket = restore_receiver!(listener, client, socket, map, map)
      transfer!(client, socket, link, tag, true, true)
      assert_receive {:graviton_mq, ^client, {:session, 1, {:aborted, ^link, 0}}}, 1_000
      refute_received {:graviton_mq, ^client, {:delivery, _, 1, ^link, _, _}}
      restore_receiver!(listener, client, socket, Value.map([]), Value.map([]))
    end

    test "a complete empty peer map retires a receiver-only tag on the next reconnect" do
      {listener, client, socket, link} = resumable_receiver!()
      tag = Value.binary("retired")
      delivery!(client, socket, link, tag, false)

      socket =
        restore_receiver!(
          listener,
          client,
          socket,
          Value.map([{tag, Value.null()}]),
          Value.map([])
        )

      restore_receiver!(listener, client, socket, Value.map([]), Value.map([]))
    end

    test "recovery on the wire omits the partner's terminus and waits for its response" do
      {listener, client} = client!([])
      socket = handshake!(listener, client)
      session!(client, socket, 1)

      for role <- [:sender, :receiver] do
        name = "recover-#{role}"
        identity = {Value.string(name), role}
        assert {:ok, ref} = Client.attach(client, 1, name, role, address: Value.string("q"))
        assert {0, %Attach{} = original} = recv_frame!(socket)
        :ok = :gen_tcp.send(socket, partner_reply(original, role, 9))
        assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:ok, ^identity}}}, 1_000
        assert {:ok, hold} = Client.suspend(client, 1, identity)
        assert {0, %Detach{closed: %Value{value: false}}} = recv_frame!(socket)
        :ok = :gen_tcp.send(socket, frame(%Detach{handle: Value.uint(9)}))
        assert_receive {:graviton_mq, ^client, {:operation, ^hold, {:ok, ^identity}}}, 1_000
        assert {:ok, back} = Client.recover_link(client, 1, name, role)
        assert {0, %Attach{unsettled: nil} = recovery} = recv_frame!(socket)
        assert recovery.name == original.name
        assert recovery.role == original.role

        if role == :sender do
          assert %Attach{source: %Source{}, target: nil} = recovery
        else
          assert %Attach{source: nil, target: %Target{}} = recovery
        end

        refute_received {:graviton_mq, ^client, {:operation, ^back, _}}

        :ok =
          :gen_tcp.send(
            socket,
            partner_reply(recovery, role, if(role == :sender, do: 10, else: 11))
          )

        assert_receive {:graviton_mq, ^client, {:operation, ^back, {:ok, ^identity}}}, 1_000
      end
    end

    test "a reconnect grants fresh receiver credit once and reports admission errors" do
      for {credit, outcome, counts} <- [
            {nil, nil, %{restored: 2, failed: 0}},
            {{2, 2_097_152}, {:ok, 2}, %{restored: 3, failed: 0}},
            {{1, 1}, {:error, :demand_not_admitted}, %{restored: 2, failed: 1}}
          ] do
        {listener, client} =
          client!(
            reconnect: [max_attempts: 1, delay: 10],
            reconnect_credit: credit,
            max_operations: 1
          )

        socket = handshake!(listener, client)
        session!(client, socket, 1)
        name = "receiver-#{System.unique_integer([:positive])}"
        identity = {Value.string(name), :receiver}
        assert {:ok, ref} = Client.attach(client, 1, name, :receiver, address: Value.string("q"))
        accept_receiver!(socket)
        assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:ok, ^identity}}}, 1_000
        assert [] == drain_frames(socket)

        assert {:ok, requested} = Client.request(client, 1, identity, 1, 1_048_576)
        assert_receive {:graviton_mq, ^client, {:operation, ^requested, {:ok, 1}}}, 1_000
        assert %Flow{link_credit: %Value{value: 1}} = recv_pdu!(socket)
        :ok = :gen_tcp.close(socket)

        socket = handshake!(listener, client)
        assert {0, %Begin{}} = recv_frame!(socket)
        :ok = :gen_tcp.send(socket, begin_frame(0))
        accept_receiver!(socket)

        assert_receive {:graviton_mq, ^client,
                        {:restored, {:link, 1, ^identity}, {:ok, ^identity}}},
                       1_000

        if outcome do
          assert_receive {:graviton_mq, ^client, {:restored, {:credit, 1, ^identity}, ^outcome}},
                         1_000
        end

        assert_receive {:graviton_mq, ^client, {:restore_complete, ^counts}}, 1_000
        assert %{owner: :active, intent: %{links: 1}} = Client.status(client)

        if outcome == {:ok, 2},
          do: assert(%Flow{link_credit: %Value{value: 2}} = recv_pdu!(socket))

        assert [] == drain_frames(socket)
        refute_received {:graviton_mq, ^client, {:restored, {:credit, _, _}, _}}
      end
    end

    test "declared Sessions and Links are restored in order and reported; in-flight ones are not" do
      {listener, client} = client!(reconnect: [max_attempts: 2, delay: 20, max_delay: 20])
      socket = handshake!(listener, client)
      session!(client, socket, 2)
      session!(client, socket, 1)
      channel = 1
      kept = sender!(client, socket, channel, "kept", 9)
      refused = sender!(client, socket, channel, "refused-later", 10)

      assert {:ok, inflight} =
               Client.attach(client, 1, "in-flight", :sender, address: Value.string("q"))

      assert {^channel, %Attach{}} = recv_frame!(socket)
      assert %{intent: %{sessions: 2, links: 2}} = Client.status(client)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:operation, ^inflight, {:unknown, :closed}}}, 1_000
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
      socket = handshake!(listener, client)

      # Ascending Session identity: Session 1 gets the first channel.
      assert {0, %Begin{}} = recv_frame!(socket)
      assert {1, %Begin{}} = recv_frame!(socket)
      assert %{owner: :restoring, restoring: 4} = Client.status(client)
      assert {:error, :restoring} = Client.send_message(client, 1, kept, <<0, 0x53, 0x77, 0x40>>)

      assert {:error, :restoring} =
               Client.attach(client, 1, "new", :sender, address: Value.string("q"))

      :ok = :gen_tcp.send(socket, begin_frame(0) <> begin_frame(1))
      assert_receive {:graviton_mq, ^client, {:restored, {:session, 1}, {:ok, 1}}}, 1_000
      assert_receive {:graviton_mq, ^client, {:restored, {:session, 2}, {:ok, 2}}}, 1_000
      assert {0, %Attach{name: %Value{value: "kept"}} = first} = recv_frame!(socket)
      assert {0, %Attach{name: %Value{value: "refused-later"}} = second} = recv_frame!(socket)
      :ok = :gen_tcp.send(socket, attach_reply(first, 0, 9) <> refusal(second, 0, 10))
      assert_receive {:graviton_mq, ^client, {:restored, {:link, 1, ^kept}, {:ok, ^kept}}}, 1_000

      assert_receive {:graviton_mq, ^client, {:restored, {:link, 1, ^refused}, {:error, _}}},
                     1_000

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 3, failed: 1}}},
                     1_000

      assert %{owner: :active, restoring: 0, intent: %{sessions: 2, links: 1}} =
               Client.status(client)

      refute Enum.any?(
               drain_frames(socket),
               &match?({_, %Attach{name: %Value{value: "in-flight"}}}, &1)
             )
    end

    test "a restoration timing out while the Endpoint is closing stays declared (D13)" do
      {listener, client} =
        client!(
          idle_timeout_ms: 200,
          operation_timeout_ms: 300,
          close_timeout_ms: 500,
          reconnect: [max_attempts: 2, delay: 20, max_delay: 20]
        )

      socket = handshake!(listener, client)
      session!(client, socket, 1)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:disconnected, :closed}}, 1_000
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
      socket = handshake!(listener, client)

      # Silent peer: the idle Close begins, then the Begin's deadline fires
      # while the Endpoint is still closing.
      assert {0, %Begin{}} = recv_frame!(socket)
      assert {0, %Close{}} = recv_frame!(socket, 2_000)
      assert_receive {:graviton_mq, ^client, {:disconnected, _}}, 2_000
      refute_received {:graviton_mq, ^client, {:restored, {:session, 1}, _}}
      assert %{intent: %{sessions: 1}} = Client.status(client)
      # The budget reset when the peer's Open arrived.
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
      socket = handshake!(listener, client)
      assert {0, %Begin{}} = recv_frame!(socket)
    end

    test "the first successful connection reports no restoration, even after failed attempts" do
      {listener, client} = client!(reconnect: [max_attempts: 2, delay: 20, max_delay: 20])
      {:ok, refused} = :gen_tcp.accept(listener, 1_000)
      :ok = :gen_tcp.close(refused)
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
      handshake!(listener, client)
      refute_receive {:graviton_mq, ^client, {:restore_complete, _}}, 200
      assert %{owner: :active} = Client.status(client)
    end

    test "host detach and End remove declarations at admission" do
      {listener, client} = client!(reconnect: [max_attempts: 1, delay: 20, max_delay: 20])
      socket = handshake!(listener, client)
      session!(client, socket, 1)
      session!(client, socket, 2)
      link = sender!(client, socket, 0, "detached", 9)
      assert {:ok, _} = Client.detach(client, 1, link)
      assert {:ok, _} = Client.end_session(client, 2)
      assert %{intent: %{sessions: 1, links: 0}} = Client.status(client)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 1_000
      socket = handshake!(listener, client)
      assert {0, %Begin{}} = recv_frame!(socket)
      :ok = :gen_tcp.send(socket, begin_frame(0))

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 1, failed: 0}}},
                     1_000

      assert drain_frames(socket) == []
    end

    test "an empty intent still reports completion after every reconnect, never on first connect" do
      {listener, client} = client!(reconnect: [max_attempts: 1, delay: 20, max_delay: 20])
      socket = handshake!(listener, client)
      refute_received {:graviton_mq, ^client, {:restore_complete, _}}
      :ok = :gen_tcp.close(socket)
      handshake!(listener, client)

      assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 0, failed: 0}}},
                     1_000
    end
  end

  defmodule FaultIO do
    alias GravitonMQ.Client.CheckpointStore.IO, as: Real
    defdelegate open(path), to: Real
    defdelegate write(file, bytes), to: Real
    defdelegate sync(file), to: Real
    defdelegate close(file), to: Real
    defdelegate rename(a, b), to: Real

    def sync_directory(path) do
      if Process.get(:fail_directory_sync), do: {:error, :eio}, else: Real.sync_directory(path)
    end
  end

  describe "client checkpoints" do
    @describetag :tmp_dir

    test "pending restoration batches reserve all saved Session and Link slots", %{tmp_dir: dir} do
      limits = [max_sessions: 10, max_operations: 16, session_options: [max_links: 10]]
      {listener, first} = client!([persistence: [directory: dir]] ++ limits)
      socket = handshake!(listener, first)
      for sid <- 1..10, do: session!(first, socket, sid)
      for n <- 1..10, do: sender!(first, socket, 0, "saved-#{n}", n)
      kill!(first)

      options = restart_options(listener, dir) ++ limits
      second = start_supervised!({Client, options}, id: make_ref(), restart: :temporary)
      socket = handshake!(listener, second)

      # Eight Begins on the wire, two only in the saved intent.
      for channel <- 0..7, do: assert({^channel, %Begin{}} = recv_frame!(socket))
      assert {:error, :restoring} = Client.open_session(second, 11)
      :ok = :gen_tcp.send(socket, Enum.map(0..7, &begin_frame/1))

      for channel <- 8..9 do
        assert {^channel, %Begin{}} = recv_frame!(socket)
        :ok = :gen_tcp.send(socket, begin_frame(channel))
      end

      # The Session is already live, but two of its Links are still queued.
      replies =
        for n <- 1..8 do
          assert {0, %Attach{} = local} = recv_frame!(socket)
          attach_reply(local, 0, n)
        end

      assert {:error, :restoring} =
               Client.attach(second, 1, "extra", :sender, address: Value.string("q"))

      assert {:error, :restoring} = Client.recover_link(second, 1, "extra", :sender)
      :ok = :gen_tcp.send(socket, replies)

      for n <- 9..10 do
        assert {0, %Attach{} = local} = recv_frame!(socket)
        :ok = :gen_tcp.send(socket, attach_reply(local, 0, n))
      end

      assert_receive {:graviton_mq, ^second, {:restore_complete, %{restored: 20, failed: 0}}},
                     5_000

      assert {:error, :session_limit} = Client.open_session(second, 11)
      kill!(second)
      third = start_supervised!({Client, options}, id: make_ref(), restart: :temporary)
      assert %{intent: %{sessions: 10, links: 10}} = Client.status(third)
    end

    test "a failed publish marker never reaches the wire or returns successful admission",
         %{tmp_dir: dir} do
      {listener, client} = client!(persistence: [directory: dir, io: __MODULE__.FaultIO])
      socket = handshake!(listener, client)
      session!(client, socket, 1)
      sender = sender!(client, socket, 0, "s", 9)
      monitor = Process.monitor(client)

      :sys.replace_state(client, fn state ->
        Process.put(:fail_directory_sync, true)
        state
      end)

      assert {:error, {:persistence, {:unknown, :eio}}} =
               Client.send_message(client, 1, sender, "never emitted", recovery_id: "attempt")

      assert_receive {:graviton_mq, ^client, {:storage_error, {:unknown, :eio}}}, 5_000
      assert_receive {:DOWN, ^monitor, :process, ^client, :normal}, 5_000
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 1_000)

      next = restart_client!(listener, dir)
      assert_receive {:graviton_mq, ^next, {:recovered_publication, "attempt", :unknown}}, 5_000
    end

    test "disjoint file signatures and single ownership protect both local clients", %{
      tmp_dir: dir
    } do
      Process.flag(:trap_exit, true)
      opts = [container_id: "a", persistence: [directory: dir]]
      first = start_supervised!({Client, opts}, restart: :temporary)
      assert {:error, {:persistence, :locked}} = Client.start_link(opts)
      assert {:error, :locked} = GravitonMQ.Client.MQTT.Store.open(directory: dir)
      GenServer.stop(first)
      assert {:error, :corrupt_checkpoint} = GravitonMQ.Client.MQTT.Store.open(directory: dir)
      mqtt = Path.join(dir, "mqtt")
      assert {:ok, store, nil} = GravitonMQ.Client.MQTT.Store.open(directory: mqtt)
      assert :ok = GravitonMQ.Client.MQTT.Store.close(store)

      assert {:error, {:persistence, :corrupt_checkpoint}} =
               Client.start_link(container_id: "client", persistence: [directory: mqtt])

      File.write!(Path.join(dir, "checkpoint"), "truncated")
      assert {:error, {:persistence, :corrupt_checkpoint}} = Client.start_link(opts)
    end

    test "a changed binding is refused before connection and a changed peer sees no declaration",
         %{tmp_dir: dir} do
      {listener, first} = client!(persistence: [directory: dir])
      socket = handshake!(listener, first)
      session!(first, socket, 1)
      opts = restart_options(listener, dir)
      GenServer.stop(first)
      Process.flag(:trap_exit, true)

      for changed <- [
            [container_id: "different"],
            [host: "localhost"],
            [hostname: "vhost"],
            [sasl: :anonymous],
            [transport: :tls]
          ] do
        assert {:error, {:persistence, :identity_mismatch}} =
                 Client.start_link(Keyword.merge(opts, changed))
      end

      second = restart_client!(listener, dir)
      {:ok, socket} = :gen_tcp.accept(listener, 5_000)
      assert {:ok, @header} = :gen_tcp.recv(socket, 8, 5_000)
      assert %Open{} = recv_pdu!(socket)

      :ok =
        :gen_tcp.send(socket, @header <> frame(%{open() | container_id: Value.string("wrong")}))

      assert_receive {:graviton_mq, ^second, {:disconnected, :remote_container_changed}}, 5_000
      refute_received {:graviton_mq, ^second, {:connected, _}}
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 1_000)
      GenServer.stop(second)

      third = restart_client!(listener, dir)
      socket = handshake!(listener, third)
      assert %Begin{} = recv_pdu!(socket)
      :ok = :gen_tcp.send(socket, begin_frame(0))
      assert_receive {:graviton_mq, ^third, {:restore_complete, %{restored: 1}}}, 5_000
    end

    test "an interrupted send reopens as unknown even when killed before sender credit",
         %{tmp_dir: dir} do
      {listener, first} = client!(persistence: [directory: dir], max_operations: 1)
      socket = handshake!(listener, first)
      session!(first, socket, 1)
      sender = sender!(first, socket, 0, "s", 9)

      assert {:error, :invalid_recovery_id} =
               Client.send_message(first, 1, sender, "body", recovery_id: "")

      assert {:ok, _} = Client.send_message(first, 1, sender, "body", recovery_id: "one")
      assert {:error, :publication_in_progress} = Client.ack_publication(first, "one")

      assert {:error, :publication_limit} =
               Client.send_message(first, 1, sender, "body", recovery_id: "two")

      kill!(first)
      second = restart_client!(listener, dir)
      assert_receive {:graviton_mq, ^second, {:recovered_publication, "one", :unknown}}, 5_000
      assert :ok = Client.ack_publication(second, "one")
    end

    test "an unsynchronized session completion never escapes as a success", %{tmp_dir: dir} do
      {listener, client} = client!(persistence: [directory: dir])
      socket = handshake!(listener, client)
      monitor = Process.monitor(client)
      File.mkdir!(Path.join(dir, ".checkpoint.pending"))
      {:ok, op} = Client.open_session(client, 1)
      assert %Begin{} = recv_pdu!(socket)
      :ok = :gen_tcp.send(socket, begin_frame(0))
      assert_receive {:graviton_mq, ^client, {:storage_error, {:failed, _}}}, 5_000
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:unknown, :storage_error}}}, 5_000
      assert_receive {:DOWN, ^monitor, :process, ^client, :normal}, 5_000
      refute_received {:graviton_mq, ^client, {:operation, ^op, {:ok, _}}}
      File.rmdir!(Path.join(dir, ".checkpoint.pending"))
      assert %{intent: %{sessions: 0}} = Client.status(restart_client!(listener, dir))
    end

    test "a failed replacement checkpoint sends no End and preserves the previous identity",
         %{tmp_dir: dir} do
      {listener, first, socket, link} = resumable_receiver!(true, persistence: [directory: dir])
      tag = Value.binary("held")
      delivery!(first, socket, link, tag, false)
      monitor = Process.monitor(first)
      File.mkdir!(Path.join(dir, ".checkpoint.pending"))
      assert {:error, {:persistence, {:failed, _}}} = Client.replace_session(first, 1, 2)
      assert_receive {:DOWN, ^monitor, :process, ^first, :normal}, 5_000
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 1_000)
      File.rmdir!(Path.join(dir, ".checkpoint.pending"))
      second = restart_client!(listener, dir)
      restore_receiver!(listener, second, socket, unsettled([tag]), unsettled([tag]), true)
      assert_receive {:graviton_mq, ^second, {:restored, {:link, 1, ^link}, {:ok, ^link}}}, 1_000
    end

    test "the replacement identity and partial tag survive process death before the End reply", %{
      tmp_dir: dir
    } do
      {listener, first, socket, link} = resumable_receiver!(true, persistence: [directory: dir])
      tag = Value.binary("interrupted")
      assert {:ok, _} = Client.request(first, 1, link, 1, 1024)
      assert %Flow{} = recv_pdu!(socket)
      send_fragment!(socket, 0, tag, "unsaved-partial-prefix")
      assert %Flow{handle: nil} = recv_pdu!(socket)
      assert {:ok, _} = Client.replace_session(first, 1, 2)
      assert %End{} = recv_pdu!(socket)
      refute File.read!(Path.join(dir, "checkpoint")) =~ "unsaved-partial-prefix"
      kill!(first)
      second = restart_client!(listener, dir)
      restore_receiver!(listener, second, socket, unsettled([tag]), unsettled([tag]), true)
      assert_receive {:graviton_mq, ^second, {:restored, {:link, 2, ^link}, {:ok, ^link}}}, 1_000
      assert %{intent: %{sessions: 1, links: 1}} = Client.status(second)
    end

    test "a partial Transfer persists its tag, never its payload, and an abort forgets it",
         %{tmp_dir: dir} do
      {listener, first, socket, link} = resumable_receiver!(true, persistence: [directory: dir])
      tag = Value.binary("restart-tag")
      {:ok, _} = Client.request(first, 1, link, 1, 1024)
      assert %Flow{} = recv_pdu!(socket)

      payload = "not-a-complete-message"
      send_fragment!(socket, 0, tag, payload)

      eventually!(fn -> File.read!(Path.join(dir, "checkpoint")) =~ tag.value end)
      refute File.read!(Path.join(dir, "checkpoint")) =~ payload
      refute_received {:graviton_mq, ^first, {:delivery, _, _, _, _, _}}
      kill!(first)
      second = restart_client!(listener, dir)

      socket =
        restore_receiver!(listener, second, socket, unsettled([tag]), unsettled([tag]), true)

      transfer!(second, socket, link, tag, true, true)
      assert_receive {:graviton_mq, ^second, {:session, 1, {:aborted, ^link, 0}}}, 5_000
      kill!(second)
      third = restart_client!(listener, dir)
      restore_receiver!(listener, third, socket, unsettled([]), unsettled([]), true)
    end
  end

  defp restart_options(listener, dir) do
    {:ok, port} = :inet.port(listener)

    [
      host: "127.0.0.1",
      port: port,
      container_id: "reconnect-client",
      persistence: [directory: dir]
    ]
  end

  defp restart_client!(listener, dir),
    do:
      start_supervised!({Client, restart_options(listener, dir)},
        restart: :temporary,
        id: make_ref()
      )

  defp kill!(client) do
    monitor = Process.monitor(client)
    Process.exit(client, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^client, :killed}, 5_000
  end

  defp unsettled(tags), do: Value.map(Enum.map(tags, &{&1, Value.null()}))

  defp resumable_receiver!(durable \\ false, opts \\ []) do
    {listener, client} = client!(Keyword.merge([reconnect: [max_attempts: 1, delay: 10]], opts))
    socket = handshake!(listener, client)
    session!(client, socket, 1)
    link = {Value.string("resumable"), :receiver}

    assert {:ok, operation} =
             Client.attach(client, 1, "resumable", :receiver,
               address: Value.string("q"),
               max_message_bytes: 1024,
               resume_timeout: 30,
               durable_terminus: durable
             )

    assert %Attach{unsettled: nil, source: %Source{timeout: %Value{value: 30}}} =
             local = recv_pdu!(socket)

    assert local.source.durable == Value.uint(if(durable, do: 2, else: 0))
    :ok = :gen_tcp.send(socket, partner_reply(local, :receiver, 9))
    assert_receive {:graviton_mq, ^client, {:operation, ^operation, {:ok, ^link}}}, 1_000
    {listener, client, socket, link}
  end

  defp restore_session!(listener, client, socket, peer) do
    :ok = :gen_tcp.close(socket)
    socket = handshake!(listener, client, peer)
    assert {0, %Begin{}} = recv_frame!(socket)
    :ok = :gen_tcp.send(socket, begin_frame(0))
    socket
  end

  defp restore_receiver!(listener, client, socket, expected, response, durable \\ false) do
    socket = restore_session!(listener, client, socket, "peer")
    assert %Attach{unsettled: ^expected} = local = recv_pdu!(socket)
    assert local.source.durable == Value.uint(if(durable, do: 2, else: 0))
    :ok = :gen_tcp.send(socket, partner_reply(%{local | unsettled: response}, :receiver, 9))
    assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 2, failed: 0}}}, 1_000
    socket
  end

  defp delivery!(client, socket, link, tag, resumed, id \\ 0) do
    raw = transfer!(client, socket, link, tag, resumed, false, id)
    assert_receive {:graviton_mq, ^client, {:delivery, ref, 1, ^link, ^raw, metadata}}, 1_000
    assert metadata.delivery_tag == tag
    assert Map.get(metadata, :resumed, false) == resumed
    assert %Flow{handle: nil} = recv_pdu!(socket)
    ref
  end

  defp send_fragment!(socket, id, tag, payload) do
    {:ok, pdu} =
      Performative.encode(%Transfer{
        handle: Value.uint(9),
        delivery_id: Value.uint(id),
        delivery_tag: tag,
        message_format: Value.uint(0),
        more: Value.boolean(true)
      })

    :ok =
      :gen_tcp.send(
        socket,
        <<8 + byte_size(pdu) + byte_size(payload)::32, 2, 0, 0::16, pdu::binary, payload::binary>>
      )
  end

  defp transfer!(client, socket, link, tag, resumed, aborted, id \\ 0, sid \\ 1) do
    assert {:ok, requested} = Client.request(client, sid, link, 1, 1_048_576)
    assert_receive {:graviton_mq, ^client, {:operation, ^requested, {:ok, 1}}}, 1_000
    assert %Flow{link_credit: %Value{value: 1}} = recv_pdu!(socket)

    {:ok, pdu} =
      Performative.encode(%Transfer{
        handle: Value.uint(9),
        delivery_id: Value.uint(id),
        delivery_tag: tag,
        message_format: Value.uint(0),
        resume: Value.boolean(resumed),
        aborted: Value.boolean(aborted)
      })

    raw = if aborted, do: <<>>, else: <<0, 83, 117, 160, 1, 42>>

    :ok =
      :gen_tcp.send(
        socket,
        <<8 + byte_size(pdu) + byte_size(raw)::32, 2, 0, 0::16, pdu::binary, raw::binary>>
      )

    raw
  end

  defp session!(client, socket, identity) do
    assert {:ok, operation} = Client.open_session(client, identity)
    assert {channel, %Begin{}} = recv_frame!(socket)
    :ok = :gen_tcp.send(socket, begin_frame(channel))
    assert_receive {:graviton_mq, ^client, {:operation, ^operation, {:ok, ^identity}}}, 1_000
  end

  defp accept_receiver!(socket) do
    assert {0, %Attach{role: %Value{value: true}} = local} = recv_frame!(socket)
    :ok = :gen_tcp.send(socket, partner_reply(local, :receiver, 9))
  end

  defp partner_reply(local, :sender, handle), do: attach_reply(local, 0, handle)

  defp partner_reply(local, :receiver, handle) do
    frame(%{
      local
      | handle: Value.uint(handle),
        role: Value.boolean(false),
        source: local.source || %Source{address: Value.string("q")},
        target: %Target{address: Value.string("q")},
        initial_delivery_count: Value.uint(0)
    })
  end

  defp sender!(client, socket, channel, name, handle) do
    session = channel_session(client, channel)

    assert {:ok, operation} =
             Client.attach(client, session, name, :sender, address: Value.string("q"))

    assert {^channel, %Attach{} = local} = recv_frame!(socket)
    :ok = :gen_tcp.send(socket, attach_reply(local, channel, handle))
    identity = {Value.string(name), :sender}
    assert_receive {:graviton_mq, ^client, {:operation, ^operation, {:ok, ^identity}}}, 1_000
    identity
  end

  # Sessions opened as 2 then 1 hold channels 0 and 1; tests pass the channel.
  defp channel_session(_client, 0), do: 1
  defp channel_session(_client, 1), do: 1

  defp begin_frame(channel),
    do:
      frame(
        %Begin{
          remote_channel: Value.ushort(channel),
          next_outgoing_id: Value.uint(0),
          incoming_window: Value.uint(16),
          outgoing_window: Value.uint(16)
        },
        channel
      )

  defp attach_reply(local, channel, handle),
    do:
      frame(
        %{
          local
          | handle: Value.uint(handle),
            role: Value.boolean(true),
            source: %Source{address: Value.string("q")},
            target: %Target{address: Value.string("q")},
            initial_delivery_count: nil
        },
        channel
      )

  defp refusal(local, channel, handle),
    do:
      frame(
        %{
          local
          | handle: Value.uint(handle),
            role: Value.boolean(true),
            source: %Source{address: Value.string("q")},
            target: nil,
            initial_delivery_count: nil
        },
        channel
      ) <>
        frame(
          %Detach{
            handle: Value.uint(handle),
            closed: Value.boolean(true),
            error: %Error{condition: Value.symbol("amqp:not-found")}
          },
          channel
        )

  defp drain_frames(socket, frames \\ []) do
    case :gen_tcp.recv(socket, 4, 100) do
      {:ok, <<size::32>>} ->
        {:ok, rest} = :gen_tcp.recv(socket, size - 4, 1_000)
        {:ok, frame, <<>>} = Frame.decode(<<size::32, rest::binary>>)

        case Performative.decode(frame.body) do
          {:ok, pdu, _} -> drain_frames(socket, [{frame.channel, pdu} | frames])
          _heartbeat -> drain_frames(socket, frames)
        end

      {:error, :timeout} ->
        Enum.reverse(frames)
    end
  end

  defp client!(options) do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false])
    on_exit(fn -> :gen_tcp.close(listener) end)
    {:ok, port} = :inet.port(listener)

    options =
      Keyword.merge([container_id: "reconnect-client", host: "127.0.0.1", port: port], options)

    {listener,
     start_supervised!(
       Supervisor.child_spec({Client, options}, id: make_ref(), restart: :temporary)
     )}
  end

  # Accepts one connection, completes header + Open and waits for :connected.
  defp handshake!(listener, client, peer \\ "peer") do
    {:ok, socket} = :gen_tcp.accept(listener, 2_000)
    on_exit(fn -> :gen_tcp.close(socket) end)
    assert {:ok, @header} = :gen_tcp.recv(socket, 8, 1_000)
    assert %Open{} = recv_pdu!(socket)
    :ok = :gen_tcp.send(socket, @header <> frame(%{open() | container_id: Value.string(peer)}))
    assert_receive {:graviton_mq, ^client, {:connected, ^peer}}, 1_000
    socket
  end

  defp open, do: %Open{container_id: Value.string("peer"), max_frame_size: Value.uint(512)}

  defp frame(pdu, channel \\ 0) do
    {:ok, bytes} = Performative.encode(pdu)
    <<8 + byte_size(bytes)::32, 2, 0, channel::16, bytes::binary>>
  end

  defp recv_pdu!(socket, timeout \\ 1_000) do
    {_channel, pdu} = recv_frame!(socket, timeout)
    pdu
  end

  defp recv_frame!(socket, timeout \\ 1_000) do
    assert {:ok, <<size::32>>} = :gen_tcp.recv(socket, 4, timeout)
    assert {:ok, rest} = :gen_tcp.recv(socket, size - 4, timeout)
    assert {:ok, frame, <<>>} = Frame.decode(<<size::32, rest::binary>>)
    assert {:ok, pdu, _payload} = Performative.decode(frame.body)
    {frame.channel, pdu}
  end

  defp eventually!(predicate, timeout \\ 2_000),
    do: until!(predicate, System.monotonic_time(:millisecond) + timeout)

  defp until!(predicate, deadline) do
    unless predicate.() do
      assert System.monotonic_time(:millisecond) < deadline
      Process.sleep(5)
      until!(predicate, deadline)
    end
  end

  test "the password provider runs once per attempt and no password outlives sasl-init" do
    test = self()
    suffix = Integer.to_string(System.unique_integer([:positive]))
    calls = :counters.new(1, [])

    provider = fn ->
      :counters.add(calls, 1, 1)
      send(test, :provided)
      "rotating-password-" <> suffix
    end

    {listener, client} =
      client!(
        sasl: {:plain, "user", provider},
        allow_insecure_plain: true,
        reconnect: [max_attempts: 1, delay: 20, max_delay: 20]
      )

    for attempt <- 1..2 do
      {:ok, socket} = :gen_tcp.accept(listener, 2_000)
      on_exit(fn -> :gen_tcp.close(socket) end)
      assert {:ok, @sasl} = :gen_tcp.recv(socket, 8, 1_000)
      assert_receive :provided, 1_000

      :ok =
        :gen_tcp.send(
          socket,
          @sasl <> sasl_frame(%Mechanisms{server_mechanisms: Value.symbol("PLAIN")})
        )

      assert %Init{initial_response: %Value{value: response}} = read_sasl!(socket)
      assert {:ok, %Plain{password: "rotating-password-" <> ^suffix}} = Plain.parse(response)

      :ok =
        :gen_tcp.send(
          socket,
          sasl_frame(%Outcome{code: Value.ubyte(0)}) <> @header <> frame(open())
        )

      assert {:ok, @header} = :gen_tcp.recv(socket, 8, 1_000)
      assert %Open{} = recv_pdu!(socket)
      assert_receive {:graviton_mq, ^client, {:connected, "peer"}}, 1_000
      assert :counters.get(calls, 1) == attempt
      refute_retained!(client, "rotating-password-" <> suffix)
      if attempt == 1, do: :gen_tcp.close(socket)
    end

    refute_received :provided
  end

  defp sasl_frame(body) do
    {:ok, bytes} = SASLCodec.encode_frame(body)
    bytes
  end

  defp read_sasl!(socket) do
    {:ok, <<size::32, _::binary>> = header} = :gen_tcp.recv(socket, 8, 1_000)
    {:ok, body} = :gen_tcp.recv(socket, size - 8, 1_000)

    {:ok, %Envelope{type: :sasl} = frame, <<>>} =
      Frame.decode(header <> body, Limits.default(), types: [:sasl])

    {:ok, decoded} = SASLCodec.decode(frame.body)
    decoded
  end

  defp refute_retained!(client, secret) do
    state = :sys.get_state(client)
    refute inspect(state, limit: :infinity, printable_limit: :infinity) =~ secret
    refute :binary.match(:erlang.term_to_binary(state), secret) != :nomatch
    refute inspect(Client.status(client)) =~ secret
    refute inspect(:sys.get_status(client), limit: :infinity) =~ secret
  end
end
