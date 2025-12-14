package com.kvstore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe key-value store with concurrent access support.
 * Uses ReadWriteLock for optimal read/write performance.
 */
public class KeyValueStore {
    
    private static final Logger logger = LoggerFactory.getLogger(KeyValueStore.class);
    
    private final Map<String, String> store;
    private final ReadWriteLock lock;
    
    public KeyValueStore() {
        this.store = new HashMap<>();
        this.lock = new ReentrantReadWriteLock();
    }
    
    /**
     * Get a value by key.
     * @param key the key to look up
     * @return the value, or null if not found
     */
    public String get(String key) {
        lock.readLock().lock();
        try {
            return store.get(key);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Set a key-value pair.
     * @param key the key
     * @param value the value
     */
    public void set(String key, String value) {
        lock.writeLock().lock();
        try {
            store.put(key, value);
            logger.debug("Set key '{}' = '{}'", key, value);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Delete a key from the store.
     * @param key the key to delete
     * @return true if the key existed and was deleted
     */
    public boolean delete(String key) {
        lock.writeLock().lock();
        try {
            boolean existed = store.containsKey(key);
            if (existed) {
                store.remove(key);
                logger.debug("Deleted key '{}'", key);
            }
            return existed;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Get all key-value pairs.
     * @return a copy of all stored data
     */
    public Map<String, String> getAll() {
        lock.readLock().lock();
        try {
            return new HashMap<>(store);
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get the number of keys in the store.
     * @return the count of keys
     */
    public int size() {
        lock.readLock().lock();
        try {
            return store.size();
        } finally {
            lock.readLock().unlock();
        }
    }
}
