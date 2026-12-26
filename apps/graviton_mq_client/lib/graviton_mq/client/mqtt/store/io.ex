defmodule GravitonMQ.Client.MQTT.Store.IO do
  @moduledoc false
  alias GravitonMQ.Client.CheckpointStore.IO, as: LocalIO

  defdelegate open(path), to: LocalIO
  defdelegate write(file, bytes), to: LocalIO
  defdelegate sync(file), to: LocalIO
  defdelegate close(file), to: LocalIO
  defdelegate rename(source, destination), to: LocalIO
  defdelegate sync_directory(path), to: LocalIO
end
