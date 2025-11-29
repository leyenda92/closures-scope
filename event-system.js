// Sistema de Event Bus usando closures y module pattern
const EventBus = (function() {
  const listeners = new Map();

  function validarTipo(evento, callback) {
    if (typeof evento !== 'string' || evento.trim().length === 0) {
      throw new Error('El nombre del evento debe ser un string no vacío');
    }
    if (typeof callback !== 'function') {
      throw new Error('El callback debe ser una función');
    }
  }

  return {
    on: function(evento, callback) {
      validarTipo(evento, callback);

      if (!listeners.has(evento)) {
        listeners.set(evento, new Set());
      }

      listeners.get(evento).add(callback);

      return function() {
        listeners.get(evento).delete(callback);
      };
    },

    off: function(evento, callback) {
      if (listeners.has(evento)) {
        listeners.get(evento).delete(callback);
      }
    },

    emit: function(evento, ...datos) {
      if (typeof evento !== 'string') {
        throw new Error('El nombre del evento debe ser un string');
      }

      if (listeners.has(evento)) {
        const callbacks = listeners.get(evento);
        callbacks.forEach(callback => {
          try {
            callback(...datos);
          } catch (error) {
            console.error(`Error en callback para evento '${evento}':`, error);
          }
        });
      }
    },

    once: function(evento, callback) {
      validarTipo(evento, callback);

      const remover = this.on(evento, function(...datos) {
        callback(...datos);
        remover();
      });
    },

    debug: function() {
      const info = {};
      for (const [evento, callbacks] of listeners) {
        info[evento] = callbacks.size;
      }
      return info;
    },

    clear: function() {
      listeners.clear();
    }
  };
})();

// Sistema de Cache con TTL y estrategias de eviction
const CacheManager = (function(eventBus) {
  const cache = new Map();
  const metadata = new Map();
  const accessOrder = [];
  const insertOrder = [];
  
  let stats = {
    hits: 0,
    misses: 0,
    evictions: 0,
    sets: 0
  };

  let config = {
    maxSize: 100,
    defaultTTL: 60000,
    evictionStrategy: 'LRU'
  };

  function ahora() {
    return Date.now();
  }

  function estaExpirado(key) {
    if (!metadata.has(key)) return true;
    
    const meta = metadata.get(key);
    if (meta.expireAt && ahora() > meta.expireAt) {
      return true;
    }
    return false;
  }

  function limpiarExpirados() {
    const keysExpiradas = [];
    
    for (const [key, meta] of metadata.entries()) {
      if (meta.expireAt && ahora() > meta.expireAt) {
        keysExpiradas.push(key);
      }
    }

    keysExpiradas.forEach(key => {
      cache.delete(key);
      metadata.delete(key);
      removerDeOrden(key);
      eventBus.emit('cache:expired', { key, timestamp: ahora() });
    });

    return keysExpiradas.length;
  }

  function removerDeOrden(key) {
    const accessIndex = accessOrder.indexOf(key);
    if (accessIndex !== -1) {
      accessOrder.splice(accessIndex, 1);
    }

    const insertIndex = insertOrder.indexOf(key);
    if (insertIndex !== -1) {
      insertOrder.splice(insertIndex, 1);
    }
  }

  function actualizarAcceso(key) {
    const index = accessOrder.indexOf(key);
    if (index !== -1) {
      accessOrder.splice(index, 1);
    }
    accessOrder.push(key);

    const meta = metadata.get(key);
    if (meta) {
      meta.lastAccess = ahora();
      meta.accessCount++;
    }
  }

  function evict() {
    if (cache.size === 0) return null;

    let keyToEvict = null;

    switch (config.evictionStrategy) {
      case 'LRU':
        keyToEvict = accessOrder[0];
        break;
      
      case 'FIFO':
        keyToEvict = insertOrder[0];
        break;
      
      case 'LFU':
        let minAccess = Infinity;
        for (const [key, meta] of metadata.entries()) {
          if (meta.accessCount < minAccess) {
            minAccess = meta.accessCount;
            keyToEvict = key;
          }
        }
        break;

      case 'RANDOM':
        const keys = Array.from(cache.keys());
        keyToEvict = keys[Math.floor(Math.random() * keys.length)];
        break;

      default:
        keyToEvict = accessOrder[0];
    }

    if (keyToEvict) {
      const valor = cache.get(keyToEvict);
      cache.delete(keyToEvict);
      metadata.delete(keyToEvict);
      removerDeOrden(keyToEvict);
      stats.evictions++;
      
      eventBus.emit('cache:eviction', {
        key: keyToEvict,
        valor,
        strategy: config.evictionStrategy,
        timestamp: ahora()
      });
    }

    return keyToEvict;
  }

  function necesitaEviction() {
    return cache.size >= config.maxSize;
  }

  setInterval(() => {
    limpiarExpirados();
  }, 5000);

  return {
    set: function(key, valor, ttl = config.defaultTTL) {
      limpiarExpirados();

      if (necesitaEviction() && !cache.has(key)) {
        evict();
      }

      const expireAt = ttl ? ahora() + ttl : null;

      cache.set(key, valor);
      metadata.set(key, {
        createdAt: ahora(),
        lastAccess: ahora(),
        expireAt,
        accessCount: 0,
        ttl
      });

      if (!insertOrder.includes(key)) {
        insertOrder.push(key);
      }
      
      if (!accessOrder.includes(key)) {
        accessOrder.push(key);
      }

      stats.sets++;

      eventBus.emit('cache:set', { 
        key, 
        valor, 
        ttl,
        timestamp: ahora() 
      });

      return true;
    },

    get: function(key) {
      limpiarExpirados();

      if (!cache.has(key)) {
        stats.misses++;
        eventBus.emit('cache:miss', { 
          key, 
          timestamp: ahora() 
        });
        return undefined;
      }

      if (estaExpirado(key)) {
        this.delete(key);
        stats.misses++;
        eventBus.emit('cache:miss', { 
          key, 
          reason: 'expired',
          timestamp: ahora() 
        });
        return undefined;
      }

      actualizarAcceso(key);
      stats.hits++;

      const valor = cache.get(key);
      eventBus.emit('cache:hit', { 
        key, 
        valor,
        timestamp: ahora() 
      });

      return valor;
    },

    has: function(key) {
      limpiarExpirados();
      return cache.has(key) && !estaExpirado(key);
    },

    delete: function(key) {
      const tenia = cache.has(key);
      cache.delete(key);
      metadata.delete(key);
      removerDeOrden(key);

      if (tenia) {
        eventBus.emit('cache:delete', { 
          key, 
          timestamp: ahora() 
        });
      }

      return tenia;
    },

    clear: function() {
      const size = cache.size;
      cache.clear();
      metadata.clear();
      accessOrder.length = 0;
      insertOrder.length = 0;
      
      eventBus.emit('cache:clear', { 
        itemsCleared: size,
        timestamp: ahora() 
      });
    },

    invalidate: function(patron) {
      limpiarExpirados();
      
      const keysInvalidadas = [];
      
      if (typeof patron === 'string') {
        for (const key of cache.keys()) {
          if (key.includes(patron)) {
            keysInvalidadas.push(key);
          }
        }
      } else if (patron instanceof RegExp) {
        for (const key of cache.keys()) {
          if (patron.test(key)) {
            keysInvalidadas.push(key);
          }
        }
      } else if (typeof patron === 'function') {
        for (const [key, valor] of cache.entries()) {
          if (patron(key, valor)) {
            keysInvalidadas.push(key);
          }
        }
      }

      keysInvalidadas.forEach(key => this.delete(key));

      eventBus.emit('cache:invalidate', {
        patron: patron.toString(),
        keysInvalidadas,
        count: keysInvalidadas.length,
        timestamp: ahora()
      });

      return keysInvalidadas.length;
    },

    getStats: function() {
      const hitRate = stats.hits + stats.misses > 0 
        ? ((stats.hits / (stats.hits + stats.misses)) * 100).toFixed(2)
        : '0.00';

      return {
        hits: stats.hits,
        misses: stats.misses,
        evictions: stats.evictions,
        sets: stats.sets,
        hitRate: hitRate + '%',
        size: cache.size,
        maxSize: config.maxSize
      };
    },

    resetStats: function() {
      stats = {
        hits: 0,
        misses: 0,
        evictions: 0,
        sets: 0
      };
      
      eventBus.emit('cache:statsReset', { timestamp: ahora() });
    },

    configure: function(opciones) {
      if (opciones.maxSize !== undefined) {
        config.maxSize = opciones.maxSize;
      }
      if (opciones.defaultTTL !== undefined) {
        config.defaultTTL = opciones.defaultTTL;
      }
      if (opciones.evictionStrategy !== undefined) {
        const estrategias = ['LRU', 'FIFO', 'LFU', 'RANDOM'];
        if (estrategias.includes(opciones.evictionStrategy)) {
          config.evictionStrategy = opciones.evictionStrategy;
        }
      }

      eventBus.emit('cache:configured', { 
        config: { ...config },
        timestamp: ahora() 
      });
    },

    getConfig: function() {
      return { ...config };
    },

    getMetadata: function(key) {
      if (!metadata.has(key)) return null;
      
      const meta = metadata.get(key);
      return {
        ...meta,
        ttlRemaining: meta.expireAt ? Math.max(0, meta.expireAt - ahora()) : null,
        isExpired: estaExpirado(key)
      };
    },

    getAllKeys: function() {
      limpiarExpirados();
      return Array.from(cache.keys());
    },

    size: function() {
      limpiarExpirados();
      return cache.size;
    }
  };
})(EventBus);

// Monitor de eventos del cache
const CacheMonitor = (function(eventBus) {
  const eventLog = [];
  let isMonitoring = true;

  eventBus.on('cache:hit', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'HIT', ...data });
    console.log(`✅ Cache HIT: ${data.key}`);
  });

  eventBus.on('cache:miss', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'MISS', ...data });
    console.log(`❌ Cache MISS: ${data.key}${data.reason ? ` (${data.reason})` : ''}`);
  });

  eventBus.on('cache:eviction', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'EVICTION', ...data });
    console.log(`🗑️  Cache EVICTION: ${data.key} (strategy: ${data.strategy})`);
  });

  eventBus.on('cache:set', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'SET', ...data });
    console.log(`💾 Cache SET: ${data.key} (TTL: ${data.ttl}ms)`);
  });

  eventBus.on('cache:delete', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'DELETE', ...data });
    console.log(`🔥 Cache DELETE: ${data.key}`);
  });

  eventBus.on('cache:invalidate', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'INVALIDATE', ...data });
    console.log(`🔄 Cache INVALIDATE: ${data.count} items (patron: ${data.patron})`);
  });

  eventBus.on('cache:expired', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'EXPIRED', ...data });
    console.log(`⏰ Cache EXPIRED: ${data.key}`);
  });

  eventBus.on('cache:clear', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'CLEAR', ...data });
    console.log(`🧹 Cache CLEAR: ${data.itemsCleared} items removed`);
  });

  eventBus.on('cache:configured', function(data) {
    if (!isMonitoring) return;
    eventLog.push({ tipo: 'CONFIG', ...data });
    console.log(`⚙️  Cache CONFIGURED:`, data.config);
  });

  return {
    pausar: function() {
      isMonitoring = false;
      console.log('⏸️  Monitor pausado');
    },

    reanudar: function() {
      isMonitoring = true;
      console.log('▶️  Monitor reanudado');
    },

    getLog: function() {
      return [...eventLog];
    },

    clearLog: function() {
      eventLog.length = 0;
      console.log('🗑️  Log del monitor limpiado');
    },

    getResumen: function() {
      const resumen = {
        total: eventLog.length,
        hits: eventLog.filter(e => e.tipo === 'HIT').length,
        misses: eventLog.filter(e => e.tipo === 'MISS').length,
        evictions: eventLog.filter(e => e.tipo === 'EVICTION').length,
        sets: eventLog.filter(e => e.tipo === 'SET').length,
        deletes: eventLog.filter(e => e.tipo === 'DELETE').length,
        invalidations: eventLog.filter(e => e.tipo === 'INVALIDATE').length,
        expired: eventLog.filter(e => e.tipo === 'EXPIRED').length
      };
      return resumen;
    }
  };
})(EventBus);

// Demostración completa del sistema
console.log('🚀 SISTEMA DE CACHE CON TTL Y ESTRATEGIAS DE EVICTION\n');

console.log('📊 CONFIGURACIÓN INICIAL');
console.log('Estrategia:', CacheManager.getConfig().evictionStrategy);
console.log('Tamaño máximo:', CacheManager.getConfig().maxSize);
console.log('TTL por defecto:', CacheManager.getConfig().defaultTTL + 'ms\n');

console.log('=== PRUEBA 1: SET Y GET BÁSICO ===\n');
CacheManager.set('usuario:1', { nombre: 'Juan', edad: 30 }, 10000);
CacheManager.set('usuario:2', { nombre: 'María', edad: 25 }, 10000);
CacheManager.set('producto:1', { titulo: 'Laptop', precio: 1200 }, 10000);

console.log('\nObteniendo valores:');
console.log('Usuario 1:', CacheManager.get('usuario:1'));
console.log('Usuario 2:', CacheManager.get('usuario:2'));
console.log('Producto inexistente:', CacheManager.get('producto:999'));

console.log('\n=== PRUEBA 2: ESTADÍSTICAS ===\n');
console.log(CacheManager.getStats());

console.log('\n=== PRUEBA 3: TTL Y EXPIRACIÓN ===\n');
CacheManager.set('temporal', 'Este dato expira pronto', 2000);
console.log('Valor temporal:', CacheManager.get('temporal'));

setTimeout(() => {
  console.log('\n⏰ Después de 3 segundos:');
  console.log('Valor temporal (expirado):', CacheManager.get('temporal'));
}, 3000);

setTimeout(() => {
  console.log('\n=== PRUEBA 4: INVALIDACIÓN POR PATRÓN ===\n');
  CacheManager.set('usuario:3', { nombre: 'Pedro' }, 60000);
  CacheManager.set('usuario:4', { nombre: 'Ana' }, 60000);
  CacheManager.set('admin:1', { nombre: 'Admin' }, 60000);
  
  console.log('Keys antes de invalidar:', CacheManager.getAllKeys());
  console.log('\nInvalidando usuarios...');
  CacheManager.invalidate('usuario:');
  console.log('Keys después de invalidar:', CacheManager.getAllKeys());
}, 4000);

setTimeout(() => {
  console.log('\n=== PRUEBA 5: ESTRATEGIAS DE EVICTION ===\n');
  
  CacheManager.configure({ maxSize: 5, evictionStrategy: 'LRU' });
  CacheManager.clear();
  CacheManager.resetStats();
  
  console.log('Llenando cache hasta el límite (5 items)...\n');
  for (let i = 1; i <= 5; i++) {
    CacheManager.set(`item:${i}`, { valor: i * 10 }, 60000);
  }
  
  console.log('Accediendo a item:2 y item:4 (mover al final de LRU)');
  CacheManager.get('item:2');
  CacheManager.get('item:4');
  
  console.log('\nAgregando item:6 (debería expulsar item:1)...\n');
  CacheManager.set('item:6', { valor: 60 }, 60000);
  
  console.log('Items en cache:', CacheManager.getAllKeys());
}, 6000);

setTimeout(() => {
  console.log('\n=== PRUEBA 6: ESTRATEGIA FIFO ===\n');
  
  CacheManager.configure({ evictionStrategy: 'FIFO' });
  CacheManager.clear();
  
  console.log('Llenando cache con FIFO...\n');
  for (let i = 1; i <= 5; i++) {
    CacheManager.set(`fifo:${i}`, { valor: i }, 60000);
  }
  
  console.log('Agregando fifo:6 (debería expulsar fifo:1)...\n');
  CacheManager.set('fifo:6', { valor: 6 }, 60000);
  
  console.log('Items en cache:', CacheManager.getAllKeys());
}, 8000);

setTimeout(() => {
  console.log('\n=== PRUEBA 7: METADATA ===\n');
  
  CacheManager.set('meta-test', { data: 'test' }, 10000);
  CacheManager.get('meta-test');
  CacheManager.get('meta-test');
  CacheManager.get('meta-test');
  
  console.log('Metadata de meta-test:');
  console.log(CacheManager.getMetadata('meta-test'));
}, 10000);

setTimeout(() => {
  console.log('\n=== PRUEBA 8: ESTADÍSTICAS FINALES ===\n');
  console.log('Estadísticas del cache:');
  console.log(CacheManager.getStats());
  
  console.log('\nResumen del monitor:');
  console.log(CacheMonitor.getResumen());
  
  console.log('\n✅ Todas las pruebas completadas exitosamente!');
}, 12000);

console.log('\n⏳ Ejecutando pruebas asíncronas...\n');