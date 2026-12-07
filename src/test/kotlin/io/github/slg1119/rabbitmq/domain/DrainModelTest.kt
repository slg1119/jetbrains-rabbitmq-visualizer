package io.github.slg1119.rabbitmq.domain

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class DrainModelTest {
    private val minute=60000.0
    private fun samples(vararg depths:Int, net:Int=0)=depths.mapIndexed { i,d -> DrainSample(i*minute,d.toDouble(),0.0,maxOf(0.0,net/60.0),maxOf(0.0,-net/60.0)) }
    @Test fun emptyAndUnknown() {
        assertEquals(DrainEstimate.Empty,estimateDrain(samples(10,0),minute))
        assertEquals(DrainEstimate.Unknown,estimateDrain(samples(10),0.0))
        assertEquals(DrainEstimate.Unknown,estimateDrain(emptyList(),0.0))
    }
    @Test fun agreeingRates() = assertEquals(DrainEstimate.Draining(12*minute,"high"),estimateDrain(samples(140,130,120,net=-10),2*minute))
    @Test fun conflictingRates() = assertEquals(DrainEstimate.Draining(12*minute,"low"),estimateDrain(samples(140,130,120,net=50).map { it.copy(ready=it.ready-20,unacked=20.0) },2*minute))
    @Test fun growingAndSteady() {
        assertEquals(DrainEstimate.Growing(40.0),estimateDrain(samples(100,140,180,net=40),2*minute))
        assertEquals(DrainEstimate.Steady,estimateDrain(samples(100,100,100,net=-100),2*minute))
    }
    @Test fun noise() {
        assertEquals(DrainEstimate.Steady,estimateDrain(samples(10,12,11),2*minute))
        assertEquals(DrainEstimate.Steady,estimateDrain(samples(1000,1010,1008),2*minute))
    }
    @Test fun format() {
        assertEquals("empty",formatDrain(DrainEstimate.Empty))
        assertEquals("—",formatDrain(DrainEstimate.Unknown))
        assertEquals("steady",formatDrain(DrainEstimate.Steady))
        assertEquals("growing +40/min",formatDrain(DrainEstimate.Growing(40.0)))
        assertEquals("empty in ~12 min",formatDrain(DrainEstimate.Draining(12*minute,"high")))
        assertEquals("empty in ~3 h",formatDrain(DrainEstimate.Draining(180*minute,"low")))
    }
}
