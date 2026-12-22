using NUnit.Framework;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace CamusDb.SqlSh.Tests;

/// <summary>
/// Directory.Build.props turns on runtime async for net11.0: the compiler marks each async method with
/// MethodImplAttributes.Async and makes no state machine for it. The net10.0 build must keep the state
/// machines, because .NET 10 cannot run the other form.
/// </summary>
public sealed class TestRuntimeAsync
{
    // MethodImplAttributes.Async exists only from .NET 11, so the net10.0 build needs the value.
    private const MethodImplAttributes AsyncFlag = (MethodImplAttributes)0x2000;

    [TestCase("CamusDb.SqlSh")]
    [TestCase("RadLine")]
    public void AsyncMethodsUseTheFormOfTheTargetFramework(string assembly)
    {
        MethodInfo[] methods = Assembly.Load(assembly)
            .GetTypes()
            .SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
            .ToArray();

        string[] runtimeAsync = methods.Where(m => (m.MethodImplementationFlags & AsyncFlag) != 0).Select(Describe).ToArray();
        string[] stateMachines = methods.Where(m => m.IsDefined(typeof(AsyncStateMachineAttribute), inherit: false)).Select(Describe).ToArray();

#if NET11_0_OR_GREATER
        Assert.That(runtimeAsync, Is.Not.Empty);
        Assert.That(stateMachines, Is.Empty);
#else
        Assert.That(runtimeAsync, Is.Empty);
        Assert.That(stateMachines, Is.Not.Empty);
#endif
    }

    private static string Describe(MethodInfo method) => $"{method.DeclaringType?.FullName}.{method.Name}";
}
