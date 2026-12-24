/*
 * Copyright (C) 2021 - 2023 Elytrium
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package net.elytrium.fastprepare;

import com.velocitypowered.api.network.ProtocolVersion;
import com.velocitypowered.api.proxy.Player;
import io.papermc.crumple.BufferPreference;
import io.papermc.crumple.Crumple;
import com.velocitypowered.proxy.connection.MinecraftConnection;
import com.velocitypowered.proxy.network.Connections;
import com.velocitypowered.proxy.protocol.MinecraftPacket;
import com.velocitypowered.proxy.protocol.ProtocolUtils;
import com.velocitypowered.proxy.protocol.StateRegistry;
import com.velocitypowered.proxy.protocol.netty.MinecraftCompressorAndLengthEncoder;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.util.ReferenceCounted;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.objects.Object2IntMap;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import net.elytrium.commons.utils.reflection.ReflectionException;
import net.elytrium.fastprepare.dummy.DummyChannelHandlerContext;
import net.elytrium.fastprepare.handler.CompressionEventHandler;
import net.elytrium.fastprepare.handler.PreparedPacketEncoder;

@SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_WOULD_HAVE_BEEN_A_NPE")
public class PreparedPacketFactory {

  public static final String PREPARED_ENCODER = "fastprepare-encoder";
  public static final String COMPRESSION_HANDLER = "fastprepare-compression-handler";
  private static final MethodHandle HANDLE_COMPRESSED;
  private static final MethodHandle ALLOCATE_COMPRESSED;
  private static final MethodHandle CLIENTBOUND_FIELD;
  private static final MethodHandle GET_PROTOCOL_REGISTRY;
  private static final MethodHandle PACKET_CLASS_TO_ID;
  private static final boolean DIRECT_BYTEBUF_PREFERRED_FOR_COMPRESSOR;
  private static final boolean JAVA_CIPHER;
  private static final Map<Thread, Int2ObjectMap<MinecraftCompressorAndLengthEncoder>> COMPRESSION_ENCODERS = new ConcurrentHashMap<>();
  private static final Set<Thread> RELEASE_REQUESTED = ConcurrentHashMap.newKeySet();
  private static final ChannelHandlerContext RELEASE_CONTEXT = new DummyChannelHandlerContext(UnpooledByteBufAllocator.DEFAULT);

  private final Set<StateRegistry> stateRegistries = ConcurrentHashMap.newKeySet();
  private final PreparedPacketConstructor constructor;
  private final boolean releaseReferenceCounted;
  private final ByteBufAllocator preparedPacketAllocator;
  private final ChannelHandlerContext dummyContext;
  private boolean enableCompression;
  private int compressionThreshold;
  private volatile int compressionLevel;
  private boolean compatibilityMode;
  private boolean saveUncompressed;

  static {
    try {
      HANDLE_COMPRESSED = MethodHandles.privateLookupIn(MinecraftCompressorAndLengthEncoder.class, MethodHandles.lookup())
          .findVirtual(MinecraftCompressorAndLengthEncoder.class, "encode",
              MethodType.methodType(void.class, ChannelHandlerContext.class, ByteBuf.class, ByteBuf.class));
      ALLOCATE_COMPRESSED = MethodHandles.privateLookupIn(MinecraftCompressorAndLengthEncoder.class, MethodHandles.lookup())
          .findVirtual(MinecraftCompressorAndLengthEncoder.class, "allocateBuffer",
              MethodType.methodType(ByteBuf.class, ChannelHandlerContext.class, ByteBuf.class, boolean.class));
      CLIENTBOUND_FIELD = MethodHandles.privateLookupIn(StateRegistry.class, MethodHandles.lookup())
          .findGetter(StateRegistry.class, "clientbound", StateRegistry.PacketRegistry.class);
      GET_PROTOCOL_REGISTRY = MethodHandles.privateLookupIn(StateRegistry.PacketRegistry.class, MethodHandles.lookup())
          .findVirtual(StateRegistry.PacketRegistry.class, "getProtocolRegistry",
              MethodType.methodType(StateRegistry.PacketRegistry.ProtocolRegistry.class, ProtocolVersion.class));
      PACKET_CLASS_TO_ID = MethodHandles.privateLookupIn(StateRegistry.PacketRegistry.ProtocolRegistry.class, MethodHandles.lookup())
          .findGetter(StateRegistry.PacketRegistry.ProtocolRegistry.class, "packetClassToId", Object2IntMap.class);

      BufferPreference bufferType = Crumple.compress().bufferPreference();
      DIRECT_BYTEBUF_PREFERRED_FOR_COMPRESSOR = bufferType == BufferPreference.DIRECT_PREFERRED
          || bufferType == BufferPreference.DIRECT_REQUIRED;
      JAVA_CIPHER = !Crumple.cipher().isNative();
    } catch (NoSuchMethodException | IllegalAccessException | NoSuchFieldException e) {
      throw new ReflectionException(e);
    }
  }

  public PreparedPacketFactory(PreparedPacketConstructor constructor, StateRegistry stateRegistry, boolean enableCompression,
                               int compressionLevel, int compressionThreshold, boolean saveUncompressed,
                               boolean releaseReferenceCounted, boolean compatibilityMode) {
    this(constructor, stateRegistry, enableCompression, compressionLevel, compressionThreshold, saveUncompressed, releaseReferenceCounted,
        compatibilityMode, UnpooledByteBufAllocator.DEFAULT);
  }

  public PreparedPacketFactory(PreparedPacketConstructor constructor, StateRegistry stateRegistry, boolean enableCompression,
                               int compressionLevel, int compressionThreshold, boolean saveUncompressed, boolean releaseReferenceCounted,
                               boolean compatibilityMode, ByteBufAllocator preparedPacketAllocator) {
    this(constructor, Collections.singleton(stateRegistry), enableCompression, compressionLevel, compressionThreshold, saveUncompressed,
        releaseReferenceCounted, compatibilityMode, preparedPacketAllocator);
  }

  public PreparedPacketFactory(PreparedPacketConstructor constructor, Collection<StateRegistry> stateRegistries, boolean enableCompression,
                               int compressionLevel, int compressionThreshold, boolean saveUncompressed, boolean releaseReferenceCounted,
                               boolean compatibilityMode, ByteBufAllocator preparedPacketAllocator) {
    this.constructor = constructor;
    this.stateRegistries.addAll(stateRegistries);
    this.updateCompressor(enableCompression, compressionLevel, compressionThreshold, saveUncompressed, compatibilityMode);
    this.releaseReferenceCounted = releaseReferenceCounted;
    this.preparedPacketAllocator = preparedPacketAllocator;
    this.dummyContext = new DummyChannelHandlerContext(preparedPacketAllocator);
  }

  public void updateCompressor(boolean enableCompression, int compressionLevel,
                               int compressionThreshold, boolean saveUncompressed,
                               boolean compatibilityMode) {
    final int previousLevel = this.compressionLevel;
    this.enableCompression = enableCompression;
    this.compressionLevel = compressionLevel;
    this.compressionThreshold = compressionThreshold;
    this.saveUncompressed = saveUncompressed && enableCompression;
    this.compatibilityMode = compatibilityMode;
    if (this.dummyContext != null && previousLevel != compressionLevel) {
      RELEASE_REQUESTED.addAll(COMPRESSION_ENCODERS.keySet());
    }
  }

  public void releaseThread(Thread thread) {
    RELEASE_REQUESTED.remove(thread);
    Exception failure = PreparedPacketFactory.closeEncoders(COMPRESSION_ENCODERS.remove(thread));
    if (failure != null) {
      throw new IllegalStateException("Unable to release compression encoders", failure);
    }
  }

  private MinecraftCompressorAndLengthEncoder getThreadLocalCompressionEncoder() {
    // We're creating different compressors for different threads here to allow multithreading
    Thread thread = Thread.currentThread();
    if (RELEASE_REQUESTED.remove(thread)) {
      PreparedPacketFactory.closeEncoders(COMPRESSION_ENCODERS.remove(thread));
    }

    Int2ObjectMap<MinecraftCompressorAndLengthEncoder> encoders = COMPRESSION_ENCODERS.get(thread);
    if (encoders == null) {
      PreparedPacketFactory.releaseFinishedThreads();
      encoders = new Int2ObjectOpenHashMap<>();
      COMPRESSION_ENCODERS.put(thread, encoders);
    }

    MinecraftCompressorAndLengthEncoder encoder;
    synchronized (encoders) {
      encoder = encoders.computeIfAbsent(this.compressionLevel, level ->
          new MinecraftCompressorAndLengthEncoder(this.compressionThreshold, Crumple.compress().factory().create(level)));
    }

    encoder.setThreshold(this.compressionThreshold);
    return encoder;
  }

  private static void releaseFinishedThreads() {
    Iterator<Map.Entry<Thread, Int2ObjectMap<MinecraftCompressorAndLengthEncoder>>> iterator = COMPRESSION_ENCODERS.entrySet().iterator();
    while (iterator.hasNext()) {
      Map.Entry<Thread, Int2ObjectMap<MinecraftCompressorAndLengthEncoder>> entry = iterator.next();
      if (!entry.getKey().isAlive()) {
        iterator.remove();
        RELEASE_REQUESTED.remove(entry.getKey());
        PreparedPacketFactory.closeEncoders(entry.getValue());
      }
    }
  }

  private static Exception closeEncoders(Int2ObjectMap<MinecraftCompressorAndLengthEncoder> encoders) {
    if (encoders == null) {
      return null;
    }

    Exception failure = null;
    synchronized (encoders) {
      for (MinecraftCompressorAndLengthEncoder encoder : encoders.values()) {
        try {
          encoder.handlerRemoved(RELEASE_CONTEXT);
        } catch (Exception e) {
          if (failure == null) {
            failure = e;
          } else {
            failure.addSuppressed(e);
          }
        }
      }

      encoders.clear();
    }

    return failure;
  }

  public PreparedPacket createPreparedPacket(ProtocolVersion minVersion, ProtocolVersion maxVersion) {
    return this.constructor.construct(minVersion, maxVersion, this);
  }

  @SuppressWarnings("unchecked")
  public void encodeId(MinecraftPacket packet, ByteBuf out, ProtocolVersion version) {
    try {
      int packetId = Integer.MIN_VALUE;
      for (StateRegistry stateRegistry : this.stateRegistries) {
        StateRegistry.PacketRegistry packetRegistry = (StateRegistry.PacketRegistry) CLIENTBOUND_FIELD.invokeExact(stateRegistry);
        StateRegistry.PacketRegistry.ProtocolRegistry protocolRegistry
            = (StateRegistry.PacketRegistry.ProtocolRegistry) GET_PROTOCOL_REGISTRY.invokeExact(packetRegistry, version);
        Object2IntMap<Class<? extends MinecraftPacket>> classToId
            = (Object2IntMap<Class<? extends MinecraftPacket>>) PACKET_CLASS_TO_ID.invokeExact(protocolRegistry);
        packetId = classToId.getInt(packet.getClass());
        if (packetId != Integer.MIN_VALUE) {
          break;
        }
      }

      if (packetId == Integer.MIN_VALUE) {
        throw new IllegalArgumentException(String.format(
            "Unable to find id for packet of type %s in clientbound protocol %s.", packet.getClass().getName(), version));
      }

      ProtocolUtils.writeVarInt(out, packetId);
      packet.encode(out, ProtocolUtils.Direction.CLIENTBOUND, version);
    } catch (Throwable e) {
      throw new ReflectionException(e);
    }
  }

  public ByteBuf compress(ByteBuf packetData, boolean enableCompression) {
    return this.compress(packetData, enableCompression, this.dummyContext);
  }

  public ByteBuf compress(ByteBuf packetData, boolean enableCompression, ChannelHandlerContext ctx) {
    ByteBuf networkPacket = null;

    try {
      if (enableCompression) {
        MinecraftCompressorAndLengthEncoder encoder = this.getThreadLocalCompressionEncoder();
        networkPacket = (ByteBuf) ALLOCATE_COMPRESSED.invokeExact(encoder, ctx, packetData, false);
        HANDLE_COMPRESSED.invokeExact(encoder, ctx, packetData, networkPacket);
      } else {
        int capacity = ProtocolUtils.varIntBytes(packetData.readableBytes()) + packetData.readableBytes();
        networkPacket = JAVA_CIPHER ? ctx.alloc().heapBuffer(capacity) : ctx.alloc().directBuffer(capacity);
        ProtocolUtils.writeVarInt(networkPacket, packetData.readableBytes());
        networkPacket.writeBytes(packetData);
      }
    } catch (Throwable e) {
      if (networkPacket != null) {
        networkPacket.release();
      }

      packetData.release();
      throw new ReflectionException(e);
    }

    packetData.release();
    return networkPacket;
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version) {
    return this.encodeSingle(packet, version, this.enableCompression);
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version, ByteBufAllocator alloc) {
    return this.encodeSingle(packet, version, this.enableCompression, this.releaseReferenceCounted, alloc);
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version, boolean enableCompression) {
    return this.encodeSingle(packet, version, enableCompression, this.releaseReferenceCounted, this.preparedPacketAllocator);
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version, boolean enableCompression, boolean releaseReferenceCounted) {
    return this.encodeSingle(packet, version, enableCompression, releaseReferenceCounted, this.preparedPacketAllocator);
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version, boolean enableCompression, ByteBufAllocator alloc) {
    return this.encodeSingle(packet, version, enableCompression, this.releaseReferenceCounted, alloc);
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version, boolean enableCompression, boolean releaseReferenceCounted,
                              ByteBufAllocator alloc) {
    ChannelHandlerContext ctx = alloc == this.preparedPacketAllocator ? this.dummyContext : new DummyChannelHandlerContext(alloc);
    return this.encodeSingle(packet, version, enableCompression, releaseReferenceCounted, ctx);
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version, boolean enableCompression, ChannelHandlerContext ctx) {
    return this.encodeSingle(packet, version, enableCompression, this.releaseReferenceCounted, ctx);
  }

  public ByteBuf encodeSingle(MinecraftPacket packet, ProtocolVersion version, boolean enableCompression, boolean releaseReferenceCounted,
                              ChannelHandlerContext ctx) {
    ByteBuf packetData;

    if (enableCompression) {
      packetData = DIRECT_BYTEBUF_PREFERRED_FOR_COMPRESSOR ? ctx.alloc().directBuffer() : ctx.alloc().buffer();
    } else {
      // Ignoring Cipher there.
      // Network I/O always works better with direct buffers
      packetData = ctx.alloc().directBuffer();
    }

    try {
      this.encodeId(packet, packetData, version);
    } catch (RuntimeException | Error e) {
      packetData.release();
      throw e;
    } finally {
      if (releaseReferenceCounted && packet instanceof ReferenceCounted referenceCounted) {
        referenceCounted.release();
      }
    }

    return this.compress(packetData, version.compareTo(ProtocolVersion.MINECRAFT_1_8) >= 0 && enableCompression, ctx);
  }

  public void inject(Player player, MinecraftConnection connection, ChannelPipeline pipeline) {
    this.inject(player.isOnlineMode(), connection, pipeline);
  }

  public void inject(boolean onlineMode, MinecraftConnection connection, ChannelPipeline pipeline) {
    pipeline.addAfter(Connections.MINECRAFT_ENCODER, PREPARED_ENCODER,
        new PreparedPacketEncoder(this, connection.getProtocolVersion(), onlineMode));
    pipeline.addFirst(COMPRESSION_HANDLER, new CompressionEventHandler(this));
  }

  public void replace(ChannelPipeline pipeline) {
    pipeline.get(PreparedPacketEncoder.class).setFactory(this);
  }

  public void setShouldSendUncompressed(ChannelPipeline pipeline, boolean shouldSendUncompressed) {
    pipeline.get(PreparedPacketEncoder.class).setShouldSendUncompressed(shouldSendUncompressed);
  }

  public void deject(ChannelPipeline pipeline) {
    if (pipeline.names().contains(PREPARED_ENCODER)) {
      pipeline.remove(PreparedPacketEncoder.class);
      pipeline.remove(CompressionEventHandler.class);
    }
  }

  public boolean isCompressionEnabled() {
    return this.enableCompression;
  }

  public boolean isCompatibilityMode() {
    return this.compatibilityMode;
  }

  public boolean shouldSaveUncompressed() {
    return this.saveUncompressed;
  }

  public boolean shouldReleaseReferenceCounted() {
    return this.releaseReferenceCounted;
  }

  public ByteBufAllocator getPreparedPacketAllocator() {
    return this.preparedPacketAllocator;
  }

  public void addStateRegistries(Collection<StateRegistry> stateRegistries) {
    this.stateRegistries.addAll(stateRegistries);
  }

  public void addStateRegistry(StateRegistry stateRegistry) {
    this.stateRegistries.add(stateRegistry);
  }

  public void removeStateRegistry(StateRegistry stateRegistry) {
    this.stateRegistries.remove(stateRegistry);
  }
}
