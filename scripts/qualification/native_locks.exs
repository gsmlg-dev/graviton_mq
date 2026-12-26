# mix run --no-start scripts/qualification/native_locks.exs
# Linux only. Set TMPDIR to an existing directory on the filesystem under test.
defmodule GravitonMQ.Qualification.NativeLocks do
  alias GravitonMQ.AMQP10.Endpoint
  alias GravitonMQ.Client.AMQP10.{Checkpoint, Config, Intent}
  alias GravitonMQ.Client.MQTT.Store
  alias GravitonMQ.Storage.WAL

  def run do
    if :os.type() != {:unix, :linux}, do: raise("native locks require Linux")
    Process.flag(:trap_exit, true)
    mode = System.get_env("GRAVITON_MQ_LINUX_LOCK", "dual")
    if mode not in ["dual", "flock"], do: raise("invalid lock mode")
    IO.puts("Qualifying Linux directory locks (#{mode})")

    root =
      Path.join(
        Path.expand(System.get_env("TMPDIR") || System.tmp_dir!()),
        "graviton-locks-" <> Base.encode16(:crypto.strong_rand_bytes(16))
      )

    File.mkdir!(root)

    try do
      File.chmod!(root, 0o700)
      probe(root, :ok)
      if mode == "dual", do: legacy_holder(root)
      external_holder(root)
      IO.puts("PASS independent kernel lock checks")

      for role <- ["wal", "client", "amqp"] do
        directory = Path.join(root, role)
        link = directory <> "-alias"
        File.mkdir!(directory)
        File.ln_s!(directory, link)
        check_owner(role, directory, link)
        probe(link, :ok)
        recover(role, link)
        probe(directory, :ok)
        IO.puts("PASS #{role} owner, shared lock, alias, SIGKILL and confirmed data recovery")
      end
    after
      File.rm_rf!(root)
    end
  end

  # Check the kernel name independently. An unrelated lock implementation
  # or a generic open failure must never count as evidence of contention.
  defp probe(directory, expected) do
    conflict = expected == {:error, :eaddrinuse}
    status = if conflict, do: 79, else: 0

    {"", ^status} =
      System.cmd("flock", ["-n", "-E", "79", "--", directory, System.find_executable("true")])

    if System.get_env("GRAVITON_MQ_LINUX_LOCK", "dual") == "dual" do
      legacy_probe(directory, expected, fn -> :ok end)
    end
  end

  defp legacy_probe(directory, expected, check) do
    stat = File.stat!(directory)
    name = "graviton-wal-v1:#{stat.major_device}:#{stat.minor_device}:#{stat.inode}"

    socket =
      case :socket.open(:local, :stream, :default) do
        {:ok, socket} -> socket
        {:error, reason} -> raise "AF_UNIX stream socket open failed (#{inspect(reason)})"
      end

    try do
      case :socket.bind(socket, %{family: :local, path: <<0, name::binary>>}) do
        ^expected ->
          check.()

        result ->
          raise "abstract AF_UNIX bind returned #{inspect(result)}, expected #{inspect(expected)}"
      end
    after
      :ok = :socket.close(socket)
    end
  end

  # The utility, independent of both BEAM owners, must prevent either
  # profile from opening the directory before any checkpoint is created.
  defp external_holder(directory) do
    port =
      Port.open({:spawn_executable, System.find_executable("flock")}, [
        :binary,
        :exit_status,
        {:line, 128},
        {:args, ["-n", "-F", "--", directory, System.find_executable("cat")]}
      ])

    try do
      true = Port.command(port, "LOCKED\n")
      expect(port, {:data, {:eol, "LOCKED"}})
      check_contenders(directory)
      [] = File.ls!(directory)
    after
      close_port(port)
    end
  end

  defp legacy_holder(directory) do
    # A socket-only process cannot see flock. Dual writers must still
    # contend with that process, and unwind flock on each failed bind.
    legacy_probe(directory, :ok, fn ->
      {:error, :already_open} = wal(directory)
      {:error, :locked} = Store.open(directory: directory)
      {:error, :locked} = amqp(directory)
      {"", 0} = System.cmd("flock", ["-n", "--", directory, System.find_executable("true")])
      [] = File.ls!(directory)
    end)
  end

  defp check_contenders(path) do
    original = System.get_env("GRAVITON_MQ_LINUX_LOCK")

    try do
      for mode <- ["flock", "dual"] do
        System.put_env("GRAVITON_MQ_LINUX_LOCK", mode)
        {:error, :already_open} = wal(path)
        {:error, :locked} = Store.open(directory: path)
        {:error, :locked} = amqp(path)
      end
    after
      if original,
        do: System.put_env("GRAVITON_MQ_LINUX_LOCK", original),
        else: System.delete_env("GRAVITON_MQ_LINUX_LOCK")
    end
  end

  defp check_owner(role, directory, link) do
    paths =
      Enum.flat_map(
        [:graviton_mq_core, :graviton_mq_storage, :graviton_mq_client, :graviton_mq_amqp10],
        fn app ->
          ["-pa", Path.join(List.to_string(:code.lib_dir(app)), "ebin")]
        end
      )

    port =
      Port.open({:spawn_executable, System.find_executable("elixir")}, [
        :binary,
        :exit_status,
        {:line, 128},
        {:args, paths ++ [__ENV__.file, "owner", role, directory]}
      ])

    try do
      expect(port, {:data, {:eol, "COMMITTED"}})
      probe(directory, {:error, :eaddrinuse})

      for path <- [directory, link], do: check_contenders(path)

      true = Port.command(port, "KILL\n")
      expect(port, {:exit_status, 137})
    after
      # Closing the port on assertion failure also closes the child's stdin.
      close_port(port)
    end
  end

  defp close_port(port) do
    Port.close(port)
  rescue
    ArgumentError -> :ok
  end

  defp expect(port, event) do
    receive do
      {^port, ^event} -> :ok
      {^port, {:exit_status, code}} -> raise "lock owner exited early (#{code})"
      {^port, _} -> raise "unexpected lock owner response"
    after
      20_000 -> raise "lock owner timed out"
    end
  end

  defp wal(path), do: WAL.start_link(path: path, stream_id: "native-lock", mode: :opaque)

  # Exercise the AMQP checkpoint encoder and identity validation without
  # dialing a peer. The in-progress publication must recover as unknown.
  defp amqp(path) do
    {:ok, config} =
      Config.build(container_id: "probe", observer: self(), persistence: [directory: path])

    {:ok, endpoint} = Endpoint.new(config.endpoint_options)

    Checkpoint.open(%{
      config: config,
      endpoint: endpoint,
      store: nil,
      binding: nil,
      intent: Intent.new(),
      publications: %{},
      saved: nil,
      connected_once: false
    })
  end

  defp recover("amqp", path) do
    {:ok, %{store: %{sequence: 1}, publications: reports} = state} = amqp(path)
    true = reports == %{"confirmed" => :accepted, "pending" => :unknown}
    :ok = Checkpoint.close(state)
  end

  defp recover("wal", path) do
    {:ok, wal} = wal(path)
    {:ok, %{position: 1} = ref} = WAL.durable_through(wal)

    {:ok, [{^ref, "probe", "confirmed"}]} =
      WAL.fold_records(wal, :origin, [], fn r, type, bytes, acc ->
        {:cont, [{r, type, bytes} | acc]}
      end)

    :ok = WAL.close(wal)
  end

  defp recover("client", path) do
    {:ok, %{sequence: 1} = store, "confirmed"} = Store.open(directory: path)
    :ok = Store.close(store)
  end

  def owner(role, path) do
    # Only initialize a new, private test directory created by run/0.
    true = String.starts_with?(Path.basename(Path.dirname(path)), "graviton-locks-")
    ^role = Path.basename(path)
    %{type: :directory} = File.lstat!(path)
    [] = File.ls!(path)

    owner =
      case role do
        "wal" ->
          {:ok, wal} = wal(path)
          {:ok, %{position: 1}} = WAL.commit_records(wal, [{"probe", "confirmed"}])
          wal

        "amqp" ->
          {:ok, state} = amqp(path)
          reports = %{"confirmed" => :accepted, "pending" => :in_progress}

          {:ok, %{store: %{sequence: 1}} = saved} =
            Checkpoint.commit(%{state | publications: reports})

          saved

        "client" ->
          {:ok, store, nil} = Store.open(directory: path)
          {:ok, %{sequence: 1} = saved} = Store.commit(store, "confirmed")
          saved
      end

    IO.puts("COMMITTED")

    # Never signal a PID reported by a peer. Only this isolated VM kills itself.
    reader = Task.async(fn -> IO.gets("") end)

    if Task.yield(reader, 25_000) == {:ok, "KILL\n"} do
      System.cmd("kill", ["-KILL", System.pid()])
    end

    # Keep the store reference live and release it on EOF or handshake failure.
    case role do
      "wal" -> WAL.close(owner)
      "client" -> Store.close(owner)
      "amqp" -> Checkpoint.close(owner)
    end

    System.halt(1)
  end
end

case System.argv() do
  [] -> GravitonMQ.Qualification.NativeLocks.run()
  ["owner", role, path] -> GravitonMQ.Qualification.NativeLocks.owner(role, path)
end
