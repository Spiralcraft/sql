package spiralcraft.sql.pool;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import spiralcraft.sql.jdbc.PreparedStatementWrapper;

/**
 * A prepared statement from a pooled connection that tells the connection
 *   when it executes, so the connection knows it may hold open work.
 */
class WorkTrackingPreparedStatement
  extends PreparedStatementWrapper
{
  private final Runnable onExecute;

  WorkTrackingPreparedStatement
    (PreparedStatement statement,Runnable onExecute)
  {
    super(statement);
    this.onExecute=onExecute;
  }

  @Override
  public ResultSet executeQuery()
    throws SQLException
  {
    onExecute.run();
    return super.executeQuery();
  }

  @Override
  public int executeUpdate()
    throws SQLException
  {
    onExecute.run();
    return super.executeUpdate();
  }

  @Override
  public boolean execute()
    throws SQLException
  {
    onExecute.run();
    return super.execute();
  }

  @Override
  public int[] executeBatch()
    throws SQLException
  {
    onExecute.run();
    return super.executeBatch();
  }
}
