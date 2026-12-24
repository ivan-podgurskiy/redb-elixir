defmodule Redb.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    Registry.start_link(keys: :unique, name: Redb.Writer.Registry)
  end
end
