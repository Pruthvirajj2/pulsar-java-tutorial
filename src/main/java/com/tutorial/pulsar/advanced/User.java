package com.tutorial.pulsar.advanced;

/**
 * User POJO for demonstrating schema evolution in Pulsar
 * 
 * This class will be used with Pulsar's schema support to show:
 * - Automatic schema generation
 * - Type-safe message production/consumption
 * - Schema evolution capabilities
 */
public class User {
    private String id;
    private String name;
    private String email;
    private int age;
    private long createdAt;
    
    // Default constructor required for serialization
    public User() {
        this.createdAt = System.currentTimeMillis();
    }
    
    public User(String id, String name, String email, int age) {
        this.id = id;
        this.name = name;
        this.email = email;
        this.age = age;
        this.createdAt = System.currentTimeMillis();
    }
    
    // Getters and setters
    public String getId() {
        return id;
    }
    
    public void setId(String id) {
        this.id = id;
    }
    
    public String getName() {
        return name;
    }
    
    public void setName(String name) {
        this.name = name;
    }
    
    public String getEmail() {
        return email;
    }
    
    public void setEmail(String email) {
        this.email = email;
    }
    
    public int getAge() {
        return age;
    }
    
    public void setAge(int age) {
        this.age = age;
    }
    
    public long getCreatedAt() {
        return createdAt;
    }
    
    public void setCreatedAt(long createdAt) {
        this.createdAt = createdAt;
    }
    
    @Override
    public String toString() {
        return String.format("User{id='%s', name='%s', email='%s', age=%d, createdAt=%d}", 
                           id, name, email, age, createdAt);
    }
    
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        
        User user = (User) obj;
        return age == user.age &&
               createdAt == user.createdAt &&
               (id != null ? id.equals(user.id) : user.id == null) &&
               (name != null ? name.equals(user.name) : user.name == null) &&
               (email != null ? email.equals(user.email) : user.email == null);
    }
    
    @Override
    public int hashCode() {
        int result = id != null ? id.hashCode() : 0;
        result = 31 * result + (name != null ? name.hashCode() : 0);
        result = 31 * result + (email != null ? email.hashCode() : 0);
        result = 31 * result + age;
        result = 31 * result + (int) (createdAt ^ (createdAt >>> 32));
        return result;
    }
}




