package com.implementomnidrop.codebase.engine;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import static org.junit.jupiter.api.Assertions.assertFalse;

@SpringBootTest
@ActiveProfiles("lan")
public class NetworkInterfaceProbeTest {

    @Autowired
    private NetworkInterfaceProbe probe;

    @Test
    void testMdnsDisabledByDefaultInLanProfile() {
        assertFalse(probe.isMdnsEnabled());
        assertFalse(probe.isMdnsStarted());
    }
}
