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

  describe "publication window" do
    test "settings are opt-in and bounded" do
      opts = [container_id: "c", observer: self()]
      assert {:ok, %{publication_window: :default}} = Config.build(opts)

      for mode <- [:fixed, :adaptive], k <- [1, 65_536] do
        assert {:ok, _} = Config.build(Keyword.put(opts, :publication_window, {mode, k}))
      end

      for bad <- [true, 1, {:fixed, 0}, {:adaptive, 1.5}, {:adaptive, 65_537}, {:other, 1}] do
        assert {:error, :invalid_options} =
                 Config.build(Keyword.put(opts, :publication_window, bad))
      end
    end

    @tag :tmp_dir
    test "zero credit admits one, refuses without durable side effects and retries the same ID",
         %{tmp_dir: dir} do
      {_, client, socket, link} =
        resumable_sender!(true, publication_window: {:adaptive, 4}, persistence: [directory: dir])

      watch_publications(client)
      assert {:error, :unknown_sender} = Client.publication_status(client, 2, link)
      assert {:ok, a} = Client.send_message(client, 1, link, "a", delivery_tag: Value.binary("a"))

      assert {:ok, %{pending: 1, queued: 1, unsettled: 0, window: 1, waiting_on: :credit}} =
               Client.publication_status(client, 1, link)

      path = Path.join(dir, "checkpoint")
      saved = File.read!(path)
      timers = :sys.get_state(client).timers
      opts = [delivery_tag: Value.binary("b"), recovery_id: "retry"]
      assert {:error, :backpressure} = Client.send_message(client, 1, link, "b", opts)
      assert_receive {:client_backpressure, %{count: 1}, %{reason: :window}}
      assert File.read!(path) == saved
      assert :sys.get_state(client).timers == timers
      assert {:error, :unknown_publication} = Client.ack_publication(client, "retry")
      :ok = :gen_tcp.send(socket, grant(2))
      assert {%Transfer{delivery_id: first}, "a"} = recv_transfer!(socket)
      assert %Flow{handle: nil} = recv_pdu!(socket)
      assert {:ok, b} = Client.send_message(client, 1, link, "b", opts)
      assert {%Transfer{delivery_id: second}, "b"} = recv_transfer!(socket)

      assert {:ok, %{pending: 2, queued: 0, unsettled: 2, refusals: 1}} =
               Client.publication_status(client, 1, link)

      for {id, op} <- [{second, b}, {first, a}] do
        confirm_sender!(socket, id)
        m = completed!(:accepted)
        if op == a, do: assert(m.credit_duration > 0)
        if op == b, do: assert(m.credit_duration == 0)
        assert_receive {:graviton_mq, ^client, {:operation, ^op, {:ok, %Accepted{}}}}, 1_000
      end

      assert :ok = Client.ack_publication(client, "retry")

      assert {:ok,
              %{
                pending: 0,
                oldest_wait_us: 0,
                oldest_pending_us: 0,
                completion_interval_us: interval
              }} = Client.publication_status(client, 1, link)

      assert is_integer(interval)
      refute_received {:client_publication, _, _}
    end

    test "the FIFO head switches from credit to Session wait, then both settle" do
      {_, client, socket, link} = resumable_sender!(true, publication_window: {:fixed, 2})
      watch_publications(client)

      send_one = fn tag ->
        Client.send_message(client, 1, link, tag, delivery_tag: Value.binary(tag))
      end

      assert {:ok, a} = send_one.("a")
      assert {:ok, b} = send_one.("b")
      assert {:error, :backpressure} = send_one.("c")
      :ok = :gen_tcp.send(socket, grant(3, 0))
      await_credit!(client, link, 3)

      assert {:ok, %{waiting_on: :session, oldest_wait_us: age, queued: 2, session_frames: 0}} =
               Client.publication_status(client, 1, link)

      assert age > 0
      :ok = :gen_tcp.send(socket, grant(3, 2))
      assert {%Transfer{delivery_id: first}, "a"} = recv_transfer!(socket)
      assert {%Transfer{delivery_id: second}, "b"} = recv_transfer!(socket)
      assert {:error, :backpressure} = send_one.("c")
      assert %Flow{handle: nil} = recv_pdu!(socket)
      confirm_sender!(socket, first)
      m = completed!(:accepted)
      assert m.credit_duration > 0 and m.session_duration > 0 and m.fifo_duration == 0
      assert_receive {:graviton_mq, ^client, {:operation, ^a, {:ok, %Accepted{}}}}, 1_000
      confirm_sender!(socket, second)
      m = completed!(:accepted)
      assert m.fifo_duration > 0 and m.credit_duration == 0
      assert_receive {:graviton_mq, ^client, {:operation, ^b, {:ok, %Accepted{}}}}, 1_000

      assert {:ok, %{window: 2, pending: 0, refusals: 2}} =
               Client.publication_status(client, 1, link)
    end

    test "non-head cancellation preserves the head, then transport loss clears both clocks" do
      {_, client, socket, link} =
        resumable_sender!(true, publication_window: {:fixed, 2}, reconnect: [])

      watch_publications(client)
      assert {:ok, a} = Client.send_message(client, 1, link, "a", delivery_tag: Value.binary("a"))

      assert {:ok, b} =
               Client.send_message(client, 1, link, "b",
                 delivery_tag: Value.binary("b"),
                 timeout: 40
               )

      assert_receive {:graviton_mq, ^client, {:operation, ^b, {:error, _}}}, 2_000
      m = completed!(:error)
      assert m.fifo_duration == m.queue_duration and m.settlement_duration == 0
      assert {:ok, %{queued: 1, waiting_on: :credit}} = Client.publication_status(client, 1, link)
      :ok = :gen_tcp.close(socket)
      assert_receive {:graviton_mq, ^client, {:operation, ^a, {:error, _}}}, 2_000
      assert completed!(:error).credit_duration > 0
      assert_receive {:graviton_mq, ^client, {:disconnected, _}}, 1_000
      assert :sys.get_state(client).window == %GravitonMQ.Client.AMQP10.PublicationWindow{}
    end

    test "a later fragment limit in the same flush preserves the first emission" do
      {_, client, socket, link} =
        resumable_sender!(true,
          publication_window: {:fixed, 2},
          session_options: [max_fragments: 1]
        )

      watch_publications(client)
      assert {:ok, a} = Client.send_message(client, 1, link, "a", delivery_tag: Value.binary("a"))

      assert {:ok, b} =
               Client.send_message(client, 1, link, :binary.copy("b", 512),
                 delivery_tag: Value.binary("b")
               )

      :ok = :gen_tcp.send(socket, grant(2))
      assert {%Transfer{}, "a"} = recv_transfer!(socket)
      assert_receive {:graviton_mq, ^client, {:operation, ^a, {:unknown, :transfer_limit}}}, 2_000
      assert_receive {:graviton_mq, ^client, {:operation, ^b, {:error, :transfer_limit}}}, 2_000
      assert_receive {:client_publication, emitted, %{outcome: :unknown}}
      assert_receive {:client_publication, queued, %{outcome: :error}}
      assert emitted.settlement_duration > 0 and queued.settlement_duration == 0
      assert {:error, :unknown_sender} = Client.publication_status(client, 1, link)
    end

    test "a full window cannot mask Connection close" do
      {listener, client} = client!(publication_window: {:fixed, 1})
      socket = handshake!(listener, client)
      session!(client, socket, 1)
      link = sender!(client, socket, 0, "first", 9)
      assert {:ok, _} = Client.send_message(client, 1, link, "queued")
      assert {:error, :backpressure} = Client.send_message(client, 1, link, "blocked")
      assert {:ok, _} = Client.close(client)
      assert %Close{} = recv_pdu!(socket)
      assert {:error, :unknown_sender} = Client.publication_status(client, 1, link)
      assert {:error, :not_connected} = Client.send_message(client, 1, link, "closed")
    end

    test "independent Links admit separately, even behind a closed writer" do
      {listener, client} =
        client!(
          publication_window: {:adaptive, 4},
          max_write_bytes: 1033,
          control_reserve_bytes: 1024
        )

      socket = handshake!(listener, client)
      session!(client, socket, 1)
      one = sender!(client, socket, 0, "first", 9)
      two = sender!(client, socket, 0, "other", 10)
      :ok = :gen_tcp.send(socket, grant(4))
      await_credit!(client, one, 4)
      assert {:ok, _} = Client.send_message(client, 1, one, "one")
      assert {:error, :backpressure} = Client.send_message(client, 1, one, "blocked")
      assert {:ok, _} = Client.send_message(client, 1, two, "two")

      assert {:ok, %{waiting_on: :writer, writer_frames: 0, refusals: 1}} =
               Client.publication_status(client, 1, one)

      assert {:ok, %{waiting_on: :credit, refusals: 0}} =
               Client.publication_status(client, 1, two)
    end
  end

  defp watch_publications(client) do
    id = make_ref()
    events = for e <- [:client_publication, :client_backpressure], do: [:graviton_mq, :amqp10, e]
    :ok = :telemetry.attach_many(id, events, &__MODULE__.publication_event/4, {self(), client})
    on_exit(fn -> :telemetry.detach(id) end)
  end

  def publication_event([_, _, event], measurements, metadata, {test, client}) do
    if self() == client, do: send(test, {event, measurements, metadata})
  end

  defp completed!(outcome) do
    assert_receive {:client_publication, m, meta}, 2_000
    assert meta == %{outcome: outcome}
    assert m.count == 1 and map_size(m) == 9
    assert Enum.all?(Map.values(m), &(is_integer(&1) and &1 >= 0))
    assert m.duration == m.admission_duration + m.queue_duration + m.settlement_duration

    assert m.queue_duration ==
             m.fifo_duration + m.credit_duration + m.session_duration + m.writer_duration

    m
  end

  describe "immediate sender admission" do
    @tag :tmp_dir
    test "no credit leaves no send, timer, tag or checkpoint record and retry can settle", %{
      tmp_dir: dir
    } do
      {_, client, socket, link} = resumable_sender!(true, persistence: [directory: dir])
      tag = Value.binary("fresh")
      opts = [delivery_tag: tag, recovery_id: "attempt"]
      path = Path.join(dir, "checkpoint")
      saved = File.read!(path)
      timers = :sys.get_state(client).timers

      assert {:error, :send_not_admitted} = Client.try_send_message(client, 1, link, "no tag")

      for _ <- 1..20 do
        assert {:error, :backpressure} =
                 Client.try_send_message(client, 1, link, "deferred", opts)
      end

      assert Client.status(client).pending == 0
      assert :sys.get_state(client).timers == timers
      assert File.read!(path) == saved
      assert {:error, :unknown_publication} = Client.ack_publication(client, "attempt")

      :ok = :gen_tcp.send(socket, grant(1))
      await_credit!(client, link, 1)
      assert [] == drain_frames(socket)
      assert {:ok, op} = Client.try_send_message(client, 1, link, "retry", opts)
      assert {%Transfer{delivery_tag: ^tag, delivery_id: id}, "retry"} = recv_transfer!(socket)
      assert {:error, :publication_in_progress} = Client.ack_publication(client, "attempt")
      refute_received {:graviton_mq, ^client, {:operation, _, _}}
      confirm_sender!(socket, id)
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:ok, %Accepted{}}}}, 1_000
      assert :ok = Client.ack_publication(client, "attempt")
    end

    test "writer control reserve cannot be spent on the first Transfer" do
      {listener, client} = client!(max_write_bytes: 1025, control_reserve_bytes: 1024)
      socket = handshake!(listener, client)
      session!(client, socket, 1)
      link = sender!(client, socket, 0, "out", 9)
      :ok = :gen_tcp.send(socket, grant(1))
      await_credit!(client, link, 1)

      assert {:error, :backpressure} = Client.try_send_message(client, 1, link, "held")
      assert Client.status(client).pending == 0
      assert [] == drain_frames(socket)
      await_credit!(client, link, 1)
    end

    test "a closed Session window blocks a credited Link while a regular send can queue" do
      {listener, client} = client!([])
      socket = handshake!(listener, client)
      session!(client, socket, 1)
      link = sender!(client, socket, 0, "out", 9)
      :ok = :gen_tcp.send(socket, grant(1, 0))
      await_credit!(client, link, 1)

      assert {:error, :backpressure} = Client.try_send_message(client, 1, link, "blocked")
      assert {:ok, queued} = Client.send_message(client, 1, link, "regular")
      assert Client.status(client).pending == 1
      assert [] == drain_frames(socket)

      :ok = :gen_tcp.send(socket, grant(1))
      assert {%Transfer{delivery_id: id}, "regular"} = recv_transfer!(socket)
      :ok = :gen_tcp.send(socket, accept(id))
      assert_receive {:graviton_mq, ^client, {:operation, ^queued, {:ok, %Accepted{}}}}, 1_000
      assert Client.status(client).pending == 0
    end

    test "concurrent attempts for a single credit admit only the caller that starts a Transfer" do
      {_, client, socket, link} = resumable_sender!(true)
      :ok = :gen_tcp.send(socket, grant(1))
      await_credit!(client, link, 1)

      callers =
        for i <- 1..8 do
          Task.async(fn ->
            opts = [delivery_tag: Value.binary(<<i>>)]

            case Client.try_send_message(client, 1, link, <<i>>, opts) do
              {:ok, ref} ->
                assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:ok, %Accepted{}}}},
                               2_000

                {:settled, i}

              {:error, reason} ->
                reason
            end
          end)
        end

      assert {%Transfer{delivery_id: id, delivery_tag: tag}, <<winner>>} = recv_transfer!(socket)
      assert tag == Value.binary(<<winner>>)
      confirm_sender!(socket, id)

      assert Enum.frequencies(Task.await_many(callers)) == %{
               {:settled, winner} => 1,
               backpressure: 7
             }

      assert Client.status(client).pending == 0
    end
  end

  defp await_credit!(client, link, expected) do
    eventually!(fn ->
      session = :sys.get_state(client).endpoint.connection.sessions_by_identity[1]
      session.links_by_identity[link].credit == expected
    end)
  end

  describe "sender recovery" do
    test "common tags require explicit matching replay and new credit, missing tags stay unknown" do
      {listener, client, socket, link} = resumable_sender!()
      [a, b, extra] = Enum.map(~w(hold lost extra), &Value.binary/1)
      raw = <<0, 83, 117, 160, 3, "one">>
      assert {:error, :send_not_admitted} = Client.send_message(client, 1, link, raw)
      assert {:error, :resume_not_admitted} = Client.resume_message(client, 1, link, a, raw)
      assert {:ok, op} = Client.send_message(client, 1, link, raw, delivery_tag: a)
      assert {:ok, other} = Client.send_message(client, 1, link, raw, delivery_tag: b)

      assert {:error, :send_not_admitted} =
               Client.send_message(client, 1, link, raw, delivery_tag: b)

      for tag <- [
            Map.put(a, :extra, :not_a_wire_field),
            Value.string("malformed"),
            Value.binary(:binary.copy(<<1>>, 33))
          ] do
        assert {:error, :send_not_admitted} =
                 Client.send_message(client, 1, link, raw, delivery_tag: tag)
      end

      :ok = :gen_tcp.send(socket, grant(3))
      assert {%Transfer{delivery_tag: ^a}, ^raw} = recv_transfer!(socket)
      assert {%Transfer{delivery_tag: ^b}, ^raw} = recv_transfer!(socket)
      socket = restore_sender!(listener, client, socket, [a, b], [extra, a])
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:unknown, _}}}, 1_000
      assert_receive {:graviton_mq, ^client, {:operation, ^other, {:unknown, _}}}, 1_000

      assert_receive {:graviton_mq, ^client,
                      {:sender_recovery, 1, ^link, %{resumable: [^a], unknown: [^b]}}},
                     1_000

      for {tag, body} <- [{extra, raw}, {b, raw}, {a, raw <> "!"}, {a, :bad}] do
        assert {:error, :resume_not_admitted} = Client.resume_message(client, 1, link, tag, body)
      end

      assert {:error, :send_not_admitted} =
               Client.send_message(client, 1, link, raw, delivery_tag: a)

      assert {:error, :send_not_admitted} =
               Client.send_message(client, 1, link, raw, delivery_tag: b)

      assert {:error, :resume_not_admitted} =
               Client.resume_message(client, 1, link, a, raw, delivery_tag: b)

      assert {:ok, current} = Client.resume_message(client, 1, link, a, raw)
      assert [] == drain_frames(socket)
      :ok = :gen_tcp.send(socket, grant(1))

      assert {%Transfer{delivery_tag: ^a, delivery_id: id, resume: %Value{value: true}}, ^raw} =
               recv_transfer!(socket)

      refute_received {:graviton_mq, ^client, {:operation, ^current, _}}
      :ok = :gen_tcp.send(socket, accept(id))
      assert_receive {:graviton_mq, ^client, {:operation, ^current, {:ok, %Accepted{}}}}, 1_000
      assert {:error, :resume_not_admitted} = Client.resume_message(client, 1, link, a, raw)
      restore_sender!(listener, client, socket, [], [])
    end

    test "a resume without credit survives another loss, unlike a never emitted ordinary send" do
      {listener, client, socket, link} = resumable_sender!()
      [a, b] = Enum.map(~w(issued queued), &Value.binary/1)
      :ok = :gen_tcp.send(socket, grant(1))
      assert {:ok, _} = Client.send_message(client, 1, link, "first", delivery_tag: a)
      assert {%Transfer{}, "first"} = recv_transfer!(socket)
      assert {:ok, unsent} = Client.send_message(client, 1, link, "second", delivery_tag: b)
      socket = restore_sender!(listener, client, socket, [a], [a])
      assert_receive {:graviton_mq, ^client, {:operation, ^unsent, {:error, _}}}, 1_000
      assert {:ok, later} = Client.resume_message(client, 1, link, a, "first", timeout: 50)
      assert_receive {:graviton_mq, ^client, {:operation, ^later, {:error, :timeout}}}, 1_000
      assert {:ok, _} = Client.resume_message(client, 1, link, a, "first")
      socket = restore_sender!(listener, client, socket, [a], [a])
      assert {:ok, _} = Client.resume_message(client, 1, link, a, "first")
      :ok = :gen_tcp.send(socket, grant(1))
      assert {%Transfer{resume: %Value{value: true}}, "first"} = recv_transfer!(socket)
    end

    test "the sender rejects a changed peer without exposing the previous delivery tag" do
      {listener, client, socket, link} = resumable_sender!()
      tag = Value.binary("sender-private")
      :ok = :gen_tcp.send(socket, grant(1))
      assert {:ok, _} = Client.send_message(client, 1, link, "held", delivery_tag: tag)
      assert {%Transfer{}, "held"} = recv_transfer!(socket)
      socket = restore_session!(listener, client, socket, "other")

      assert_receive {:graviton_mq, ^client,
                      {:restored, {:link, 1, ^link}, {:error, :remote_container_changed}}},
                     1_000

      assert_receive {:graviton_mq, ^client,
                      {:sender_recovery, 1, ^link, %{resumable: [], unknown: [^tag]}}},
                     1_000

      assert [] == drain_frames(socket)
    end

    test "a durable Accepted tag requires explicit digest-verified settlement without a payload" do
      {listener, client, socket, link} = resumable_sender!(true)
      tag = Value.binary("accepted")
      :ok = :gen_tcp.send(socket, grant(1))
      assert {:ok, old} = Client.send_message(client, 1, link, "original", delivery_tag: tag)
      assert {%Transfer{}, "original"} = recv_transfer!(socket)

      socket = restore_session!(listener, client, socket, "peer")
      assert_receive {:graviton_mq, ^client, {:operation, ^old, {:unknown, _}}}, 1_000
      assert %Attach{} = request = recv_pdu!(socket)
      assert request.unsettled == unsettled([tag])

      {:ok, accepted} =
        GravitonMQ.AMQP10.Codec.DeliveryState.encode_value(
          %Accepted{},
          :performative_encode,
          :invalid_value
        )

      reply = sender_reply(%{request | unsettled: Value.map([{tag, accepted}])})
      :ok = :gen_tcp.send(socket, [reply, grant(1)])

      assert_receive {:graviton_mq, ^client,
                      {:sender_recovery, 1, ^link, %{resumable: [^tag], unknown: []}}},
                     1_000

      assert {:error, :resume_not_admitted} =
               Client.resume_message(client, 1, link, tag, "changed")

      assert [] == drain_frames(socket)
      assert {:ok, op} = Client.resume_message(client, 1, link, tag, "original")

      assert {%Transfer{
                delivery_tag: ^tag,
                delivery_id: id,
                state: %Accepted{},
                resume: %Value{value: true}
              }, <<>>} = recv_transfer!(socket)

      refute_received {:graviton_mq, ^client, {:operation, ^op, _}}
      confirm_sender!(socket, id)
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:ok, %Accepted{}}}}, 1_000
      refute_received {:graviton_mq, ^client, {:operation, ^old, _}}
      restore_sender!(listener, client, socket, [], [])
    end

    @tag :tmp_dir
    test "multiple durable digests survive client restart and only unconfirmed tags survive another",
         %{tmp_dir: dir} do
      {listener, first, socket, link} = resumable_sender!(true, persistence: [directory: dir])
      [a, b, missing] = tags = Enum.map(~w(alpha beta lost), &Value.binary/1)

      for tag <- tags do
        assert {:ok, _} =
                 Client.send_message(first, 1, link, "original-" <> tag.value, delivery_tag: tag)
      end

      :ok = :gen_tcp.send(socket, grant(3))

      for tag <- tags do
        assert {%Transfer{delivery_tag: ^tag}, body} = recv_transfer!(socket)
        assert body == "original-" <> tag.value
      end

      kill!(first)
      second = restart_client!(listener, dir)
      socket = restore_session!(listener, second, socket, "peer")
      assert %Attach{} = request = recv_pdu!(socket)
      assert request.unsettled == unsettled(tags)

      {:ok, accepted} =
        GravitonMQ.AMQP10.Codec.DeliveryState.encode_value(
          %Accepted{},
          :performative_encode,
          :invalid_value
        )

      states = Value.map([{b, accepted}, {a, accepted}])
      :ok = :gen_tcp.send(socket, [sender_reply(%{request | unsettled: states}), grant(1)])

      assert_receive {:graviton_mq, ^second,
                      {:sender_recovery, 1, ^link, %{resumable: [^a, ^b], unknown: [^missing]}}},
                     5_000

      assert {:error, :resume_not_admitted} =
               Client.resume_message(second, 1, link, b, "original-alpha")

      assert {:error, :resume_not_admitted} =
               Client.resume_message(second, 1, link, missing, "original-lost")

      assert [] == drain_frames(socket)
      assert {:ok, op} = Client.resume_message(second, 1, link, b, "original-beta")
      assert {:ok, _} = Client.resume_message(second, 1, link, a, "original-alpha")

      assert {%Transfer{delivery_id: id, delivery_tag: ^b, state: %Accepted{}}, <<>>} =
               recv_transfer!(socket)

      confirm_sender!(socket, id)
      assert_receive {:graviton_mq, ^second, {:operation, ^op, {:ok, %Accepted{}}}}, 5_000

      # The second resume is still waiting for credit. Only that tag must
      # remain in the checkpoint if the process dies here.
      kill!(second)
      third = restart_client!(listener, dir)
      socket = restore_session!(listener, third, socket, "peer")
      assert %Attach{} = request = recv_pdu!(socket)
      assert request.unsettled == unsettled([a])
      states = Value.map([{a, accepted}])
      :ok = :gen_tcp.send(socket, [sender_reply(%{request | unsettled: states}), grant(1)])

      assert_receive {:graviton_mq, ^third,
                      {:sender_recovery, 1, ^link, %{resumable: [^a], unknown: []}}},
                     5_000

      assert [] == drain_frames(socket)
      assert {:ok, retry} = Client.resume_message(third, 1, link, a, "original-alpha")

      assert {%Transfer{delivery_id: id, delivery_tag: ^a, state: %Accepted{}}, <<>>} =
               recv_transfer!(socket)

      confirm_sender!(socket, id)
      assert_receive {:graviton_mq, ^third, {:operation, ^retry, {:ok, %Accepted{}}}}, 5_000
    end

    @tag :tmp_dir
    test "a reused tag cannot persist a different digest before the next grant", %{tmp_dir: dir} do
      {listener, client, socket, link} = resumable_sender!(true, persistence: [directory: dir])
      tag = Value.binary("recent")
      :ok = :gen_tcp.send(socket, grant(1))
      assert {:ok, op} = Client.send_message(client, 1, link, "original", delivery_tag: tag)
      assert {%Transfer{delivery_id: id}, "original"} = recv_transfer!(socket)
      confirm_sender!(socket, id)
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:ok, %Accepted{}}}}, 5_000
      path = Path.join(dir, "checkpoint")
      checkpoint = File.read!(path)

      assert {:error, :send_not_admitted} =
               Client.send_message(client, 1, link, "other",
                 delivery_tag: tag,
                 recovery_id: "other-id"
               )

      assert File.read!(path) == checkpoint
      kill!(client)
      second = restart_client!(listener, dir)
      restore_sender!(listener, second, socket, [], [])
      refute_received {:graviton_mq, ^second, {:recovered_publication, "other-id", _}}
    end

    test "a failed final write retains the durable tag and reports the known outcome" do
      {listener, client, socket, link} = resumable_sender!(true)
      tag = Value.binary("lost-confirmation")
      :ok = :gen_tcp.send(socket, grant(1))
      assert {:ok, op} = Client.send_message(client, 1, link, "body", delivery_tag: tag)
      assert {%Transfer{delivery_id: id}, "body"} = recv_transfer!(socket)
      assert %Flow{handle: nil} = recv_pdu!(socket)

      # Half-close only the sender's outbound side. The outcome can still
      # arrive over TCP but the final Disposition cannot be written.
      :ok = :gen_tcp.shutdown(:sys.get_state(client).socket, :write)
      :ok = :gen_tcp.send(socket, accept(id, false))

      assert_receive {:graviton_mq, ^client,
                      {:operation, ^op,
                       {:error, {:outcome_known, %Accepted{}, {:write_failed, _}}}}},
                     1_000

      restore_sender!(listener, client, socket, [tag], [])

      assert_receive {:graviton_mq, ^client,
                      {:sender_recovery, 1, ^link, %{resumable: [], unknown: [^tag]}}},
                     1_000
    end

    test "durable senders reject a 17th queued delivery before peer credit" do
      {_, client, socket, link} = resumable_sender!(true)

      for i <- 1..16 do
        assert {:ok, _} =
                 Client.send_message(client, 1, link, "body", delivery_tag: Value.binary(<<i>>))
      end

      assert {:error, :send_not_admitted} =
               Client.send_message(client, 1, link, "overflow",
                 delivery_tag: Value.binary("overflow")
               )

      assert [] == drain_frames(socket)
    end

    test "the sender refuses a downgraded, moved, expired or incomplete Target" do
      for change <- [
            &put_in(&1.target.durable, Value.uint(0)),
            &%{&1 | rcv_settle_mode: Value.ubyte(0)},
            &%{&1 | rcv_settle_mode: nil},
            &put_in(&1.target.address, Value.string("other")),
            &put_in(&1.target.timeout, Value.uint(42)),
            &%{&1 | incomplete_unsettled: Value.boolean(true)},
            &%{&1 | unsettled: nil},
            &%{&1 | unsettled: unsettled(for i <- 1..17, do: Value.binary(<<i>>))}
          ] do
        {listener, client, socket, link} = resumable_sender!(true)
        socket = restore_session!(listener, client, socket, "peer")
        assert %Attach{unsettled: %Value{value: []}} = attach = recv_pdu!(socket)
        :ok = :gen_tcp.send(socket, sender_reply(change.(attach)))

        assert_receive {:graviton_mq, ^client,
                        {:restored, {:link, 1, ^link}, {:error, :unsupported_link}}},
                       1_000

        assert %Detach{} = recv_pdu!(socket)
      end
    end

    @tag :tmp_dir
    test "process restart restores only the tag and digest and keeps operation reports separate",
         %{tmp_dir: dir} do
      {listener, client, socket, link} = resumable_sender!(true, persistence: [directory: dir])
      tag = Value.binary("sender-tag")
      raw = "private-payload-never-saved"
      :ok = :gen_tcp.send(socket, grant(1))

      assert {:ok, _} =
               Client.send_message(client, 1, link, raw,
                 delivery_tag: tag,
                 recovery_id: "original"
               )

      assert {%Transfer{}, ^raw} = recv_transfer!(socket)
      kill!(client)
      snapshot = File.read!(Path.join(dir, "checkpoint"))
      assert snapshot =~ tag.value
      assert :binary.match(snapshot, :crypto.hash(:sha256, raw)) != :nomatch
      refute snapshot =~ raw

      second = restart_client!(listener, dir)

      assert_receive {:graviton_mq, ^second, {:recovered_publication, "original", :unknown}},
                     5_000

      socket = restore_sender!(listener, second, socket, [tag], [tag])

      assert {:error, :resume_not_admitted} =
               Client.resume_message(second, 1, link, tag, "forged")

      assert {:ok, op} = Client.resume_message(second, 1, link, tag, raw, recovery_id: "retry")
      :ok = :gen_tcp.send(socket, grant(1))

      assert {%Transfer{delivery_id: id, resume: %Value{value: true}}, ^raw} =
               recv_transfer!(socket)

      confirm_sender!(socket, id)
      assert_receive {:graviton_mq, ^second, {:operation, ^op, {:ok, %Accepted{}}}}, 5_000
      kill!(second)
      third = restart_client!(listener, dir)
      assert_receive {:graviton_mq, ^third, {:recovered_publication, "original", :unknown}}, 5_000
      assert_receive {:graviton_mq, ^third, {:recovered_publication, "retry", :accepted}}, 5_000
      restore_sender!(listener, third, socket, [], [])
    end

    @tag :tmp_dir
    test "invalid sender checkpoint records fail before dialing", %{tmp_dir: dir} do
      alias GravitonMQ.Client.CheckpointStore
      {listener, client, _, _} = resumable_sender!(false, persistence: [directory: dir])
      GenServer.stop(client)
      opts = restart_options(listener, dir)
      Process.flag(:trap_exit, true)
      digest = :crypto.hash(:sha256, "test")

      for records <- [
            ["no digest"],
            [{"bad", <<0::248>>}],
            [{"duplicate", digest}, {"duplicate", <<0::256>>}],
            [{:invalid, digest}],
            [{:binary.copy("a", 33), digest}],
            for(n <- 0..64, do: {<<n>>, digest})
          ] do
        assert {:ok, store, {1, binding, peer, _, _}} =
                 CheckpointStore.open([directory: dir], <<"GMAQ", 1>>)

        bad = {"out", :sender, "q", nil, nil, 30, false, records}

        assert {:ok, store} =
                 CheckpointStore.commit(store, {1, binding, peer, %{1 => {[], [bad]}}, %{}})

        :ok = CheckpointStore.close(store)
        assert {:error, {:persistence, :invalid_checkpoint}} = Client.start_link(opts)
      end

      assert {:error, :timeout} = :gen_tcp.accept(listener, 50)
    end

    @tag :tmp_dir
    test "a failed sender checkpoint cannot release the first Transfer", %{tmp_dir: dir} do
      {listener, client, socket, link} = resumable_sender!(false, persistence: [directory: dir])
      :ok = :gen_tcp.send(socket, grant(1))
      File.mkdir!(Path.join(dir, ".checkpoint.pending"))

      assert {:error, {:persistence, _}} =
               Client.send_message(client, 1, link, "hold", delivery_tag: Value.binary("tag"))

      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 1_000)
      File.rmdir!(Path.join(dir, ".checkpoint.pending"))
      second = restart_client!(listener, dir)
      restore_sender!(listener, second, socket, [], [])
    end
  end

  defp resumable_sender!(durable \\ false, opts \\ []) do
    {listener, client} = client!(Keyword.merge([reconnect: [max_attempts: 1, delay: 10]], opts))
    socket = handshake!(listener, client)
    session!(client, socket, 1)
    link = {Value.string("out"), :sender}

    assert {:ok, op} =
             Client.attach(client, 1, "out", :sender,
               address: Value.string("q"),
               resume_timeout: 30,
               durable_terminus: durable
             )

    assert %Attach{unsettled: nil, target: %Target{timeout: %Value{value: 30}}} =
             local = recv_pdu!(socket)

    assert local.target.durable == Value.uint(if(durable, do: 2, else: 0))
    assert local.rcv_settle_mode == Value.ubyte(if(durable, do: 1, else: 0))
    assert local.target.expiry_policy == Value.symbol("link-detach")
    :ok = :gen_tcp.send(socket, sender_reply(local))
    assert_receive {:graviton_mq, ^client, {:operation, ^op, {:ok, ^link}}}, 1_000
    {listener, client, socket, link}
  end

  defp restore_sender!(listener, client, socket, sent, remote) do
    socket = restore_session!(listener, client, socket, "peer")
    assert %Attach{} = local = recv_pdu!(socket)
    assert local.unsettled == unsettled(sent)
    :ok = :gen_tcp.send(socket, sender_reply(%{local | unsettled: unsettled(remote)}))
    assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 2, failed: 0}}}, 1_000
    socket
  end

  defp sender_reply(local),
    do:
      frame(%{
        local
        | handle: Value.uint(9),
          role: Value.boolean(true),
          initial_delivery_count: nil
      })

  defp grant(credit, window \\ 16),
    do:
      frame(%Flow{
        next_incoming_id: Value.uint(0),
        incoming_window: Value.uint(window),
        next_outgoing_id: Value.uint(0),
        outgoing_window: Value.uint(16),
        handle: Value.uint(9),
        delivery_count: Value.uint(0),
        link_credit: Value.uint(credit)
      })

  defp confirm_sender!(socket, id) do
    :ok = :gen_tcp.send(socket, accept(id, false))

    pdu =
      case recv_pdu!(socket) do
        %Flow{handle: nil} -> recv_pdu!(socket)
        pdu -> pdu
      end

    assert %Disposition{
             first: ^id,
             role: %Value{value: false},
             settled: %Value{value: true},
             state: %Accepted{}
           } = pdu
  end

  defp accept(id, settled \\ true),
    do:
      frame(%Disposition{
        role: Value.boolean(true),
        first: id,
        settled: Value.boolean(settled),
        state: %Accepted{}
      })

  defp recv_transfer!(socket) do
    assert {:ok, <<size::32>>} = :gen_tcp.recv(socket, 4, 1_000)
    assert {:ok, rest} = :gen_tcp.recv(socket, size - 4, 1_000)
    assert {:ok, frame, <<>>} = Frame.decode(<<size::32, rest::binary>>)
    assert {:ok, %Transfer{} = pdu, payload} = Performative.decode(frame.body)
    {pdu, payload}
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

    test "durability requires a resumable Link and a matching Source on reconnect" do
      {listener, client, socket, link} = resumable_receiver!(true)

      for {role, options} <- [
            {:receiver, [durable_terminus: true]},
            {:sender, [durable_terminus: true]},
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

    test "a surviving receiver advertises its first fragment and drops it once complete" do
      {listener, client, socket, link} = resumable_receiver!()
      tag = Value.binary("partial")
      assert {:ok, _} = Client.request(client, 1, link, 1, 1024)
      assert %Flow{} = recv_pdu!(socket)
      prefix = <<0, 83, 117, 160, 3, "a">>
      send_fragment!(socket, 0, tag, prefix)
      assert %Flow{handle: nil} = recv_pdu!(socket)

      position = %GravitonMQ.AMQP10.DeliveryState.Received{
        section_number: Value.uint(0),
        section_offset: Value.ulong(byte_size(prefix))
      }

      assert {:ok, encoded} =
               GravitonMQ.AMQP10.Codec.DeliveryState.encode_value(
                 position,
                 :performative_encode,
                 :invalid_value
               )

      socket =
        restore_receiver!(listener, client, socket, Value.map([{tag, encoded}]), unsettled([tag]))

      assert {:ok, _} = Client.request(client, 1, link, 1, 1024)
      assert %Flow{} = recv_pdu!(socket)

      transfer = %Transfer{
        handle: Value.uint(9),
        delivery_tag: tag,
        delivery_id: Value.uint(0),
        message_format: Value.uint(0),
        resume: Value.boolean(true),
        state: position
      }

      {:ok, pdu} = Performative.encode(transfer)
      :ok = :gen_tcp.send(socket, <<10 + byte_size(pdu)::32, 2, 0, 0::16, pdu::binary, "bc">>)
      full = prefix <> "bc"

      assert_receive {:graviton_mq, ^client, {:delivery, _, 1, ^link, ^full, %{resumed: true}}},
                     1_000

      assert %Flow{handle: nil} = recv_pdu!(socket)
      restore_receiver!(listener, client, socket, unsettled([tag]), unsettled([tag]))
    end

    @tag :tmp_dir
    test "a 4 KiB frame supports 64 tags through checkpoint restart", %{tmp_dir: dir} do
      {listener, client} = client!(persistence: [directory: dir])
      socket = handshake!(listener, client, "peer", 4096)
      session!(client, socket, 1, 64)

      assert {:ok, op} =
               Client.attach(client, 1, "many", :receiver,
                 address: Value.string("q"),
                 resume_timeout: 30,
                 max_message_bytes: 1024
               )

      accept_receiver!(socket)
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:ok, link}}}, 1_000
      tags = for n <- 0..63, do: Value.binary(<<n::256>>)
      assert {:ok, credit} = Client.request(client, 1, link, 64, 65_536)
      assert_receive {:graviton_mq, ^client, {:operation, ^credit, {:ok, 64}}}, 5_000
      assert %Flow{link_credit: %Value{value: 64}} = recv_pdu!(socket)
      raw = <<0, 83, 117, 160, 1, 42>>

      frames =
        for {tag, id} <- Enum.with_index(tags) do
          {:ok, pdu} =
            Performative.encode(%Transfer{
              handle: Value.uint(9),
              delivery_tag: tag,
              delivery_id: Value.uint(id),
              message_format: Value.uint(0)
            })

          <<8 + byte_size(pdu) + byte_size(raw)::32, 2, 0, 0::16, pdu::binary, raw::binary>>
        end

      :ok = :gen_tcp.send(socket, frames)

      for tag <- tags do
        assert_receive {:graviton_mq, ^client,
                        {:delivery, _, 1, ^link, ^raw, %{delivery_tag: ^tag}}},
                       5_000
      end

      assert {:error, :demand_not_admitted} = Client.request(client, 1, link, 1, 1024)
      kill!(client)
      second = restart_client!(listener, dir)
      socket = handshake!(listener, second, "peer", 4096)
      assert %Begin{} = recv_pdu!(socket)
      :ok = :gen_tcp.send(socket, begin_frame(0))
      assert %Attach{} = local = recv_pdu!(socket)
      assert local.unsettled == unsettled(tags)
      :ok = :gen_tcp.send(socket, partner_reply(local, :receiver, 9))

      assert_receive {:graviton_mq, ^second, {:restore_complete, %{restored: 2, failed: 0}}},
                     1_000

      delivery!(second, socket, link, List.last(tags), true)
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
      watch_publications(client)
      assert {:ok, held} = Client.send_message(client, 1, sender, "held")

      :sys.replace_state(client, fn state ->
        Process.put(:fail_directory_sync, true)
        state
      end)

      assert {:error, {:persistence, {:unknown, :eio}}} =
               Client.send_message(client, 1, sender, "never emitted", recovery_id: "attempt")

      assert_receive {:graviton_mq, ^client, {:storage_error, {:unknown, :eio}}}, 5_000

      assert_receive {:graviton_mq, ^client, {:operation, ^held, {:unknown, :storage_error}}},
                     5_000

      assert completed!(:unknown).settlement_duration == 0
      assert_receive {:DOWN, ^monitor, :process, ^client, :normal}, 5_000
      refute_received {:client_publication, _, _}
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

  defp session!(client, socket, identity, window \\ 16) do
    assert {:ok, operation} = Client.open_session(client, identity)
    assert {channel, %Begin{}} = recv_frame!(socket)
    :ok = :gen_tcp.send(socket, begin_frame(channel, window))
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

  defp begin_frame(channel, window \\ 16),
    do:
      frame(
        %Begin{
          remote_channel: Value.ushort(channel),
          next_outgoing_id: Value.uint(0),
          incoming_window: Value.uint(16),
          outgoing_window: Value.uint(window)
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
  defp handshake!(listener, client, peer \\ "peer", frame_size \\ 512) do
    {:ok, socket} = :gen_tcp.accept(listener, 2_000)
    on_exit(fn -> :gen_tcp.close(socket) end)
    assert {:ok, @header} = :gen_tcp.recv(socket, 8, 1_000)
    assert %Open{} = recv_pdu!(socket)

    :ok =
      :gen_tcp.send(
        socket,
        @header <>
          frame(%{
            open()
            | container_id: Value.string(peer),
              max_frame_size: Value.uint(frame_size)
          })
      )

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
