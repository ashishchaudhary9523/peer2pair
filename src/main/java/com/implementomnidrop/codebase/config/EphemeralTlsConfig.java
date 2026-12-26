package com.implementomnidrop.codebase.config;

import com.implementomnidrop.codebase.engine.NetworkInterfaceProbe;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.cert.X509v3CertificateBuilder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.operator.ContentSigner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.reactor.netty.NettyReactiveWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import javax.net.ssl.KeyManagerFactory;
import java.math.BigInteger;
import java.security.*;
import java.security.cert.X509Certificate;
import java.util.Date;

@Configuration
@Profile("lan")
public class EphemeralTlsConfig {
    private static final Logger logger = LoggerFactory.getLogger(EphemeralTlsConfig.class);

    static {
        Security.addProvider(new BouncyCastleProvider());
    }

    @Bean
    public WebServerFactoryCustomizer<NettyReactiveWebServerFactory> nettyCustomizer(NetworkInterfaceProbe probe) {
        return factory -> {
            try {
                KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
                keyPairGenerator.initialize(2048);
                KeyPair keyPair = keyPairGenerator.generateKeyPair();

                String ip = probe.getActiveIp();
                X500Name name = new X500Name("CN=roomdrop.local");
                Date now = new Date();
                Date expiry = new Date(now.getTime() + 24 * 60 * 60 * 1000); // 1 day

                X509v3CertificateBuilder certBuilder = new JcaX509v3CertificateBuilder(
                        name,
                        BigInteger.valueOf(System.currentTimeMillis()),
                        now,
                        expiry,
                        name,
                        keyPair.getPublic());

                certBuilder.addExtension(Extension.basicConstraints, true, new BasicConstraints(false));
                
                GeneralNames sans = new GeneralNames(new GeneralName[] {
                        new GeneralName(GeneralName.dNSName, "localhost"),
                        new GeneralName(GeneralName.dNSName, "roomdrop.local"),
                        new GeneralName(GeneralName.iPAddress, "127.0.0.1"),
                        new GeneralName(GeneralName.iPAddress, ip)
                });
                certBuilder.addExtension(Extension.subjectAlternativeName, false, sans);

                ContentSigner signer = new org.bouncycastle.operator.jcajce.JcaContentSignerBuilder("SHA256WithRSAEncryption")
                        .setProvider("BC")
                        .build(keyPair.getPrivate());
                
                X509CertificateHolder holder = certBuilder.build(signer);
                X509Certificate cert = new JcaX509CertificateConverter().setProvider("BC").getCertificate(holder);

                KeyStore ks = KeyStore.getInstance("PKCS12");
                ks.load(null, null);
                ks.setKeyEntry("omnidrop", keyPair.getPrivate(), "".toCharArray(), new java.security.cert.Certificate[]{cert});

                KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(ks, "".toCharArray());

                SslContext sslContext = SslContextBuilder.forServer(kmf).build();
                factory.addServerCustomizers(httpServer -> httpServer.secure(spec -> spec.sslContext(sslContext)));
            } catch (Exception e) {
                logger.error("Failed to generate ephemeral TLS certificate", e);
            }
        };
    }
}
