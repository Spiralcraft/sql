//
package spiralcraft.sql.pool;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;

import javax.sql.CommonDataSource;
import javax.sql.DataSource;
import javax.sql.XAConnection;
import javax.sql.XADataSource;

import spiralcraft.common.callable.Sink;
import spiralcraft.log.Level;
import spiralcraft.pool.Pool;
import spiralcraft.pool.ResourceFactory;
import spiralcraft.sql.Dialect;
import spiralcraft.sql.jdbc.ConnectionWrapper;
import spiralcraft.sql.jdbc.StatementCachingConnection;


/**
 * A Pool which manages sql database connectionss
 *
 * @author mike
 *
 * @param <T>
 */
public class ConnectionPool<T extends Connection>
  extends Pool<ConnectionPool<T>.PooledConnection>
  implements ResourceFactory<ConnectionPool<T>.PooledConnection>
{

  private CommonDataSource dataSource;
  private Dialect dialect;
  private boolean xa;
  private ConnectionFactory<T> connectionFactory
    =new ConnectionFactory<T>()
    {
      @SuppressWarnings("unchecked")
      @Override
      public T newConnection(Connection delegate)
        throws SQLException
      { return (T) delegate;
      }
      
      @SuppressWarnings("unchecked")
      @Override
      public T newConnection(Connection delegate,XAConnection ca)
        throws SQLException
      { return (T) delegate;
      }
    };
  
  
  { 
    fastCheckin=true;
    setResourceFactory(this);
    setOnCheckout
      (new Sink<PooledConnection>()
        { 
          @Override
          public void accept(PooledConnection connection) 
          { connection.checkedIn=false;
          }
        }
      );
    setOnCheckin
      (new Sink<PooledConnection>()
        { 
          @Override
          public void accept(PooledConnection connection) 
          { 
            // A connection returned to a stopped pool is discarded next, so
            //   its reset would be wasted round trips
            if (!isStarted())
            { return;
            }
            try
            { connection.reset();
            }
            catch (SQLException e)
            {
              // TODO Auto-generated catch block
              log.log(Level.WARNING,"Error resetting connection "+connection,e);
              ConnectionPool.this.discard(connection);
            }
          }
        }
      );
    
  }

  public void setDataSource(CommonDataSource dataSource)
  { 
    this.dataSource=dataSource;
    this.xa=dataSource instanceof XADataSource;
  }
  
  public void setDialect(Dialect dialect)
  { this.dialect=dialect;
  }

  @Override
  public ConnectionPool<T>.PooledConnection createResource()
    throws SQLException
  { 
    PooledConnection connection=new PooledConnection();
    return connection;
  }

  @Override
  public void discardResource(ConnectionPool<T>.PooledConnection resource)
  { resource.discard();
  }

  class PooledConnection
    extends ConnectionWrapper
  {
    // Set at checkout and at close, often on different threads
    private volatile boolean checkedIn=true;
    private boolean defaultAutoCommit;

    // Set once the pool discards this connection (overdue, or when it
    //   stops), so a return after it neither resets, reopens nor checks in
    private volatile boolean discarded;

    // Set when a statement from this connection executes, cleared by a
    //   commit, a rollback or a change of auto-commit: work may be open.
    //   Written by the borrower, read by the reset after the return queue
    //   has passed the connection over
    private boolean openWork;
    private final Runnable onExecute=() -> openWork=true;

    public PooledConnection()
      throws SQLException
    {
      this.connection=newConnection();
      try
      { this.defaultAutoCommit=connection.getAutoCommit();
      }
      catch (SQLException|RuntimeException x)
      {
        closeQuietly(connection);
        throw x;
      }
    }

    @Override
    public Statement createStatement()
      throws SQLException
    { return new WorkTrackingStatement(super.createStatement(),onExecute);
    }

    @Override
    public Statement createStatement(int type,int concurrency)
      throws SQLException
    {
      return new WorkTrackingStatement
        (super.createStatement(type,concurrency),onExecute);
    }

    @Override
    public Statement createStatement(int type,int concurrency,int holdability)
      throws SQLException
    {
      return new WorkTrackingStatement
        (super.createStatement(type,concurrency,holdability),onExecute);
    }

    @Override
    public PreparedStatement prepareStatement(String sql)
      throws SQLException
    {
      return new WorkTrackingPreparedStatement
        (super.prepareStatement(sql),onExecute);
    }

    @Override
    public PreparedStatement prepareStatement
      (String sql,int type,int concurrency)
      throws SQLException
    {
      return new WorkTrackingPreparedStatement
        (super.prepareStatement(sql,type,concurrency),onExecute);
    }

    @Override
    public PreparedStatement prepareStatement
      (String sql,int type,int concurrency,int holdability)
      throws SQLException
    {
      return new WorkTrackingPreparedStatement
        (super.prepareStatement(sql,type,concurrency,holdability),onExecute);
    }

    @Override
    public PreparedStatement prepareStatement(String sql,int autoGeneratedKeys)
      throws SQLException
    {
      return new WorkTrackingPreparedStatement
        (super.prepareStatement(sql,autoGeneratedKeys),onExecute);
    }

    @Override
    public PreparedStatement prepareStatement(String sql,int[] columnIndexes)
      throws SQLException
    {
      return new WorkTrackingPreparedStatement
        (super.prepareStatement(sql,columnIndexes),onExecute);
    }

    @Override
    public PreparedStatement prepareStatement(String sql,String[] columnNames)
      throws SQLException
    {
      return new WorkTrackingPreparedStatement
        (super.prepareStatement(sql,columnNames),onExecute);
    }

    // A callable statement is taken to open work when handed out, so it
    //   needs no wrapper; at worst a return is rolled back for nothing
    @Override
    public CallableStatement prepareCall(String sql)
      throws SQLException
    {
      openWork=true;
      return super.prepareCall(sql);
    }

    @Override
    public CallableStatement prepareCall(String sql,int type,int concurrency)
      throws SQLException
    {
      openWork=true;
      return super.prepareCall(sql,type,concurrency);
    }

    @Override
    public CallableStatement prepareCall
      (String sql,int type,int concurrency,int holdability)
      throws SQLException
    {
      openWork=true;
      return super.prepareCall(sql,type,concurrency,holdability);
    }

    @Override
    public void commit()
      throws SQLException
    {
      super.commit();
      openWork=false;
    }

    @Override
    public void rollback()
      throws SQLException
    {
      super.rollback();
      openWork=false;
    }

    @Override
    public void setAutoCommit(boolean autoCommit)
      throws SQLException
    {
      super.setAutoCommit(autoCommit);
      openWork=false;
    }
    
    private Connection newConnection()
      throws SQLException
    {
      if (!xa)
      {
        Connection nativeConn=((DataSource) dataSource).getConnection();
        if (logLevel.isFine())
        { log.fine("Connected: "+nativeConn);
        }
        try
        {
          if (dialect!=null)
          { dialect.initConnection(nativeConn);
          }
          Connection ret=new StatementCachingConnection(nativeConn);
          return connectionFactory.newConnection(ret);
        }
        catch (SQLException|RuntimeException x)
        {
          // Opened but not handed to the pool, so closed here
          closeQuietly(nativeConn);
          throw x;
        }
      }
      else
      { 
        XAConnection xa
          =((XADataSource) dataSource).getXAConnection();
        try
        {
          Connection nativeConn=xa.getConnection();
          if (logLevel.isFine())
          { log.fine("Connected: "+xa+" : "+nativeConn);
          }
          if (dialect!=null)
          { dialect.initConnection(nativeConn);
          }
          Connection ret=new StatementCachingConnection(nativeConn);
          return connectionFactory.newConnection(ret,xa);
        }
        catch (SQLException|RuntimeException x)
        {
          // Opened but not handed to the pool, so closed here
          try
          { xa.close();
          }
          catch (SQLException y)
          { log.log(Level.WARNING,"Error closing connection",y);
          }
          throw x;
        }
      }
    }
    
    public Connection getConnection()
    { return connection;
    }

    private void closeQuietly(Connection toClose)
    {
      try
      { toClose.close();
      }
      catch (SQLException x)
      { log.log(Level.WARNING,"Error closing connection",x);
      }
    }
    
    /**
     * Close the native connection for good, when the pool discards this
     *   one. The monitor orders this with a reopen in reset(): a reopen
     *   before it is closed here, and none follows it.
     */
    void discard()
    {
      Connection toClose;
      synchronized (this)
      {
        discarded=true;
        toClose=connection;
      }
      try
      { toClose.close();
      }
      catch (SQLException x)
      { log.log(Level.WARNING,"Error closing connection",x);
      }
    }

    private void reset()
      throws SQLException
    {
      if (discarded)
      { return;
      }
      try
      {
        connection.clearWarnings();

        boolean autoCommit=connection.getAutoCommit();
        // Restoring auto-commit would commit open work, so roll it back
        //   first
        if (!autoCommit && openWork && this.defaultAutoCommit)
        { connection.rollback();
        }
        if (autoCommit!=this.defaultAutoCommit)
        { connection.setAutoCommit(defaultAutoCommit);
        }
        else if (!this.defaultAutoCommit)
        { connection.rollback();
        }
        openWork=false;
      }
      catch (SQLException x)
      {
        synchronized (this)
        {
          if (discarded)
          { return;
          }
          log.log(Level.WARNING,"Discarding connection- error resetting",x);
          try
          { connection.close();
          }
          catch (SQLException y)
          { }
        
          this.connection=newConnection();
        }
      }
    }
    
    @Override
    public void close()
    { 
      if (logLevel.isFine())
      { log.fine("Connection Closed: "+toString());
      }
      if (discarded)
      {
        log.warning
          ("Connection returned after the pool discarded it (overdue, or"
          +" the pool stopped): "+toString()
          );
        return;
      }
      if (!checkedIn)
      { 
        checkedIn=true;
        ConnectionPool.this.checkin(PooledConnection.this);
     
      }
    }
  }

  public void setConnectionFactory
    (ConnectionFactory<T> connectionFactory)
  { this.connectionFactory=connectionFactory;
  }


}
