defmodule GravitonMQ.Client.MQTT.Store do
  @moduledoc false
  alias GravitonMQ.Client.CheckpointStore

  def open(options), do: CheckpointStore.open(options, <<"GMQC", 1>>)
  defdelegate commit(store, snapshot), to: CheckpointStore
  defdelegate close(store), to: CheckpointStore
end
