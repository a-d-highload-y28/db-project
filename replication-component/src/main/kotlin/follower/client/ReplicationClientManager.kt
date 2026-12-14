package follower.client

import config.ReplicationConfig
import follower.FollowerReplicationState
import follower.ReplicationClientHandler
import io.grpc.CallOptions
import io.grpc.Channel
import io.grpc.ClientCall
import io.grpc.ClientInterceptor
import io.grpc.ForwardingClientCall
import io.grpc.ForwardingClientCallListener
import io.grpc.ManagedChannelBuilder
import io.grpc.Metadata
import io.grpc.MethodDescriptor
import io.grpc.Status
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.wal.Wal
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Service
import replication.coordination.FollowerNode
import replication.coordination.ReplicaStopReason
import java.util.concurrent.TimeUnit

@Service
@FollowerNode
class ReplicationClientManager(
    config: ReplicationConfig,
    handler: ReplicationClientHandler,
    bus: ReplicationClientBus,
    private val state: FollowerReplicationState,
    private val wal: Wal,
) : SmartLifecycle, AutoCloseable {
    private val channel = ManagedChannelBuilder.forAddress(config.primaryHost, config.primaryPort)
        .usePlaintext()
        .disableRetry()
        .keepAliveTime(config.keepalive.interval.toNanos(), TimeUnit.NANOSECONDS)
        .keepAliveTimeout(config.keepalive.timeout.toNanos(), TimeUnit.NANOSECONDS)
        .keepAliveWithoutCalls(false)
        .build()
    private val stub = ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(channel)
    private val runner = ReplicationSessionRunner(config.startup, state, handler::handle) { onClose ->
        stub.withInterceptors(StreamCloseObserver(onClose)).stream(bus.messageFlow).map { it.toDto() }
    }
    private var started = false

    @Volatile
    private var connection: Job? = null

    override fun isRunning(): Boolean = connection?.isActive == true

    @Synchronized
    override fun start() {
        if (started) return
        started = true
        connection = CoroutineScope(Dispatchers.Default).launch {
            try {
                if (wal.getAt(0L) == null) {
                    runner.run()
                } else {
                    // This protocol cannot establish that the recovered log belongs to this primary.
                    state.disconnect(ReplicaStopReason.REBUILD_REQUIRED)
                }
            } finally {
                channel.shutdownNow()
            }
        }
    }

    override fun stop() {
        synchronized(this) {
            state.disconnect(ReplicaStopReason.STOPPED)
            connection?.cancel()
        }
        channel.shutdownNow()
    }

    override fun close() = stop()
}

private class StreamCloseObserver(private val signal: (Status) -> Unit) : ClientInterceptor {
    override fun <ReqT, RespT> interceptCall(
        method: MethodDescriptor<ReqT, RespT>,
        callOptions: CallOptions,
        next: Channel,
    ): ClientCall<ReqT, RespT> =
        object : ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(next.newCall(method, callOptions)) {
            override fun start(responseListener: Listener<RespT>, headers: Metadata) {
                super.start(object : ForwardingClientCallListener.SimpleForwardingClientCallListener<RespT>(responseListener) {
                    override fun onClose(status: Status, trailers: Metadata) {
                        try {
                            signal(status)
                        } finally {
                            super.onClose(status, trailers)
                        }
                    }
                }, headers)
            }
        }
}
