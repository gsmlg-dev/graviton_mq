defmodule GravitonMQ.Core.DirectoryLock do
  @moduledoc false
  @on_load :load_native
  @nifs [native_lock: 1, native_unlock: 1]

  # This module is shared by durable owners. Importing core for in-memory use
  # does not require Linux, a native compiler or a loadable shared object.
  defp load_native do
    with {:unix, :linux} <- :os.type(),
         dir when is_list(dir) <- :code.priv_dir(:graviton_mq_core) do
      :erlang.load_nif(:filename.join(dir, ~c"graviton_directory_lock"), 0)
    end

    :ok
  end

  defp native_lock(_path), do: {:error, :native_lock_unavailable}
  defp native_unlock(_handle), do: :erlang.nif_error(:native_lock_unavailable)

  def acquire(path) do
    with {:ok, mode} <- mode(),
         {:ok, handle} <- native_lock(path) do
      case legacy_lock(mode, path) do
        {:ok, socket} ->
          {:ok, {handle, socket}}

        {:error, _} = error ->
          :ok = native_unlock(handle)
          error
      end
    end
  end

  def close({handle, socket}) do
    with :ok <- native_unlock(handle) do
      if socket, do: :socket.close(socket), else: :ok
    end
  end

  defp mode do
    case System.get_env("GRAVITON_MQ_LINUX_LOCK", "dual") do
      "dual" -> {:ok, :dual}
      "flock" -> {:ok, :flock}
      _ -> {:error, :invalid_linux_lock_mode}
    end
  end

  # Old binaries know only the abstract name. Keep it until the whole
  # deployment has migrated. A denied socket is never an automatic fallback.
  defp legacy_lock(:flock, _path), do: {:ok, nil}

  defp legacy_lock(:dual, path) do
    with {:ok, stat} <- File.stat(path),
         {:ok, socket} <- :socket.open(:local, :stream, :default) do
      name = "graviton-wal-v1:#{stat.major_device}:#{stat.minor_device}:#{stat.inode}"

      case :socket.bind(socket, %{family: :local, path: <<0, name::binary>>}) do
        :ok ->
          {:ok, socket}

        {:error, reason} ->
          :socket.close(socket)
          {:error, if(reason == :eaddrinuse, do: :locked, else: reason)}
      end
    end
  end
end
