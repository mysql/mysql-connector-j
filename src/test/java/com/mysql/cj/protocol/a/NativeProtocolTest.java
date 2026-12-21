/*
 * Copyright (c) 2026, Oracle and/or its affiliates.
 *
 * This program is free software; you can redistribute it and/or modify it under the terms of the GNU General Public License, version 2.0, as published by
 * the Free Software Foundation.
 *
 * This program is designed to work with certain software that is licensed under separate terms, as designated in a particular file or component or in
 * included license documentation. The authors of MySQL hereby grant you an additional permission to link the program and your derivative works with the
 * separately licensed software that they have either included with the program or referenced in the documentation.
 *
 * Without limiting anything contained in the foregoing, this file, which is part of MySQL Connector/J, is also subject to the Universal FOSS Exception,
 * version 1.0, a copy of which can be found at http://oss.oracle.com/licenses/universal-foss-exception.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU General Public License, version 2.0, for more details.
 *
 * You should have received a copy of the GNU General Public License along with this program; if not, write to the Free Software Foundation, Inc.,
 * 51 Franklin St, Fifth Floor, Boston, MA 02110-1301 USA
 */

package com.mysql.cj.protocol.a;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.SocketException;

import org.junit.jupiter.api.Test;

import com.mysql.cj.conf.DefaultPropertySet;
import com.mysql.cj.conf.PropertySet;
import com.mysql.cj.exceptions.CJCommunicationsException;
import com.mysql.cj.exceptions.ExceptionInterceptor;
import com.mysql.cj.exceptions.FeatureNotAvailableException;
import com.mysql.cj.exceptions.SSLParamsException;
import com.mysql.cj.log.Log;
import com.mysql.cj.protocol.FullReadInputStream;
import com.mysql.cj.protocol.NetworkResources;
import com.mysql.cj.protocol.ServerSession;
import com.mysql.cj.protocol.SocketConnection;
import com.mysql.cj.protocol.SocketFactory;
import com.mysql.cj.util.Util;

/**
 * Tests for native protocol behavior.
 */
public class NativeProtocolTest {

    private static final byte[] OK_PACKET = new byte[] { 7, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0 };

    @Test
    public void testLocalInfileUrlUncPathDetection() throws Exception {
        assertTrue(NativeProtocol.isLocalInfileUrlPathNetworkPath("////host/share"));
        assertTrue(NativeProtocol.isLocalInfileUrlPathNetworkPath("/////host/share"));
        assertTrue(NativeProtocol.isLocalInfileUrlPathNetworkPath("//host/share"));
        assertTrue(NativeProtocol.isLocalInfileUrlPathNetworkPath("/\\\\host\\share"));

        assertFalse(NativeProtocol.isLocalInfileUrlPathNetworkPath("/C:/tmp/file.txt"));
        if (Util.isRunningOnWindows()) {
            assertFalse(NativeProtocol.isLocalInfileUrlPathNetworkPath("////C:/tmp/file.txt"));
        } else {
            assertTrue(NativeProtocol.isLocalInfileUrlPathNetworkPath("////C:/tmp/file.txt"));
        }
        assertFalse(NativeProtocol.isLocalInfileUrlPathNetworkPath("/tmp/file.txt"));
    }

    @Test
    public void testSendCommandPreservesCommunicationsExceptionAfterSocketCleanup() {
        StubSocket socket = new StubSocket(5000);
        StubSocketConnection socketConnection = new StubSocketConnection(socket, new byte[0], true);
        NativeProtocol protocol = createProtocol(socketConnection);

        CJCommunicationsException ex = assertThrows(CJCommunicationsException.class,
                () -> protocol.sendCommand(buildComPing(), false, 1000));

        assertTrue(ex.getCause() instanceof EOFException, "Expected EOFException cause but got: " + ex.getCause());
        assertNull(socketConnection.getMysqlSocket());
        assertEquals(1000, socket.lastSoTimeout);
    }

    @Test
    public void testSendCommandPreservesOriginalExceptionWhenTimeoutRestoreFails() {
        SocketException restoreFailure = new SocketException("restore failed");
        StubSocket socket = new StubSocket(5000) {

            @Override
            public void setSoTimeout(int timeout) throws SocketException {
                if (timeout == 5000) {
                    throw restoreFailure;
                }
                super.setSoTimeout(timeout);
            }

        };
        StubSocketConnection socketConnection = new StubSocketConnection(socket, new byte[0], false);
        NativeProtocol protocol = createProtocol(socketConnection);

        CJCommunicationsException ex = assertThrows(CJCommunicationsException.class,
                () -> protocol.sendCommand(buildComPing(), false, 1000));

        assertTrue(ex.getCause() instanceof EOFException, "Expected EOFException cause but got: " + ex.getCause());
        assertEquals(1, ex.getSuppressed().length);
        assertSame(restoreFailure, ex.getSuppressed()[0]);
    }

    @Test
    public void testSendCommandWithTimeoutWhenSocketAlreadyReleased() {
        StubSocketConnection socketConnection = new StubSocketConnection(null, new byte[0], false);
        NativeProtocol protocol = createProtocol(socketConnection);

        CJCommunicationsException ex = assertThrows(CJCommunicationsException.class,
                () -> protocol.sendCommand(buildComPing(), false, 1000));

        assertTrue(ex.getCause() instanceof IOException, "Expected IOException cause but got: " + ex.getCause());
    }

    @Test
    public void testSendCommandRestoresTimeoutOnSuccessAndReportsRestoreFailure() throws Exception {
        StubSocket socket = new StubSocket(5000);
        StubSocketConnection socketConnection = new StubSocketConnection(socket, OK_PACKET, false);
        NativeProtocol protocol = createProtocol(socketConnection);

        protocol.sendCommand(buildComPing(), false, 1000);
        assertEquals(5000, socket.getSoTimeout());

        SocketException restoreFailure = new SocketException("restore failed");
        StubSocket failingRestoreSocket = new StubSocket(5000) {

            @Override
            public void setSoTimeout(int timeout) throws SocketException {
                if (timeout == 5000) {
                    throw restoreFailure;
                }
                super.setSoTimeout(timeout);
            }

        };
        StubSocketConnection failingRestoreConnection = new StubSocketConnection(failingRestoreSocket, OK_PACKET, false);
        NativeProtocol failingRestoreProtocol = createProtocol(failingRestoreConnection);

        CJCommunicationsException ex = assertThrows(CJCommunicationsException.class,
                () -> failingRestoreProtocol.sendCommand(buildComPing(), false, 1000));
        assertSame(restoreFailure, ex.getCause());
    }

    private static NativePacketPayload buildComPing() {
        return new NativeMessageBuilder(false).buildComPing(null);
    }

    private static NativeProtocol createProtocol(StubSocketConnection socketConnection) {
        PropertySet propertySet = new DefaultPropertySet();
        NativeProtocol protocol = new NativeProtocol(null);
        protocol.init(null, socketConnection, propertySet, null);
        protocol.serverSession = new NativeServerSession(propertySet);
        return protocol;
    }

    private static class StubSocket extends Socket {

        private int soTimeout;
        int lastSoTimeout;

        StubSocket(int initialSoTimeout) {
            this.soTimeout = initialSoTimeout;
            this.lastSoTimeout = initialSoTimeout;
        }

        @Override
        public int getSoTimeout() throws SocketException {
            return this.soTimeout;
        }

        @Override
        public void setSoTimeout(int timeout) throws SocketException {
            this.soTimeout = timeout;
            this.lastSoTimeout = timeout;
        }

    }

    private static class StubSocketConnection implements SocketConnection {

        private Socket mysqlSocket;
        private FullReadInputStream mysqlInput;
        private final BufferedOutputStream mysqlOutput;
        private final boolean clearSocketOnForceClose;

        StubSocketConnection(Socket mysqlSocket, byte[] responseBytes, boolean clearSocketOnForceClose) {
            this.mysqlSocket = mysqlSocket;
            this.clearSocketOnForceClose = clearSocketOnForceClose;
            this.mysqlInput = new FullReadInputStream(new InputStream() {

                private final ByteArrayInputStream delegate = new ByteArrayInputStream(responseBytes);

                @Override
                public int read() {
                    return this.delegate.read();
                }

                @Override
                public int read(byte[] b, int off, int len) {
                    return this.delegate.read(b, off, len);
                }

                @Override
                public int available() {
                    return 0;
                }

            });
            this.mysqlOutput = new BufferedOutputStream(new ByteArrayOutputStream());
        }

        @Override
        public void connect(String host, int port, PropertySet propertySet, ExceptionInterceptor exceptionInterceptor, Log log, int loginTimeout) {
        }

        @Override
        public void performTlsHandshake(ServerSession serverSession) throws SSLParamsException, FeatureNotAvailableException, IOException {
        }

        @Override
        public void forceClose() {
            if (this.clearSocketOnForceClose) {
                this.mysqlSocket = null;
                this.mysqlInput = null;
            }
        }

        @Override
        public NetworkResources getNetworkResources() {
            return null;
        }

        @Override
        public String getHost() {
            return "localhost";
        }

        @Override
        public int getPort() {
            return 3306;
        }

        @Override
        public Socket getMysqlSocket() {
            return this.mysqlSocket;
        }

        @Override
        public FullReadInputStream getMysqlInput() throws IOException {
            if (this.mysqlInput != null) {
                return this.mysqlInput;
            }
            throw new IOException("Socket is closed.");
        }

        @Override
        public void setMysqlInput(FullReadInputStream mysqlInput) {
            this.mysqlInput = mysqlInput;
        }

        @Override
        public BufferedOutputStream getMysqlOutput() {
            return this.mysqlOutput;
        }

        @Override
        public boolean isSSLEstablished() {
            return false;
        }

        @Override
        public SocketFactory getSocketFactory() {
            return null;
        }

        @Override
        public void setSocketFactory(SocketFactory socketFactory) {
        }

        @Override
        public ExceptionInterceptor getExceptionInterceptor() {
            return null;
        }

        @Override
        public PropertySet getPropertySet() {
            return null;
        }

    }

}
